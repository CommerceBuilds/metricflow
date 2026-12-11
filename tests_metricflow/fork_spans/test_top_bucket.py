"""FORK: a request's top N reads level A bucketed into its top N members and Other, in one statement per grain.

A prototype's tests. They check what the design must hold:

1. It renders at O5 with every dataflow optimization on, and the scans don't multiply: one ranking read and one main
   read of the fact; two metrics on one fact still merge; the ranking is a subquery, or a CTE when two branches read
   it; the source-scan combiner and the filter merge both take bucketed branches.
2. Other is correct: executed, Other's row equals a `not in` read of the same rows, for a sum, a ratio, a distinct
   count, a last-year twin, a tie at the Nth place and a member whose ranking metric is NULL. These run through
   upstream's harness that executes queries, so a `--noconftest` run skips them.
3. The request's where-filters and time constraint reach the ranking, its bound values' placeholders in both reads.
4. Other is marked by a flag column, a group-by item through the selector and the aggregation, so it is told from a
   member whose key is NULL.

The render tests build their own manifest (`top_bucket_manifest/`) and render with the Postgres renderer directly, so
they need no database.
"""

from __future__ import annotations

import datetime
import logging
import pathlib
import re
from typing import Dict, FrozenSet, Iterator, List, Optional, Sequence, Tuple

import pytest
import sqlglot
from _pytest.fixtures import FixtureRequest
from metricflow_semantics.dag.mf_dag import DagId
from metricflow_semantics.dag.sequential_id import SequentialIdGenerator
from metricflow_semantics.model.semantic_manifest_lookup import SemanticManifestLookup
from metricflow_semantics.query.query_parser import MetricFlowQueryParser
from metricflow_semantics.specs.dunder_column_association_resolver import DunderColumnAssociationResolver
from metricflow_semantics.specs.top_bucket_spec import TopBucketParameter
from metricflow_semantics.test_helpers.config_helpers import MetricFlowTestConfiguration
from metricflow_semantics.test_helpers.manifest_helpers import mf_load_manifest_from_yaml_directory
from metricflow_semantics.test_helpers.time_helpers import ConfigurableTimeSource

from metricflow.dataflow.builder.dataflow_plan_builder import DataflowPlanBuilder
from metricflow.dataflow.builder.source_node import SourceNodeBuilder
from metricflow.dataflow.dataflow_plan import DataflowPlan, DataflowPlanNode
from metricflow.dataflow.nodes.order_by_limit import OrderByLimitNode
from metricflow.dataflow.nodes.top_bucket import TopBucketNode
from metricflow.dataflow.nodes.where_filter import WhereFilterNode
from metricflow.dataflow.optimizer.dataflow_optimizer_factory import DataflowPlanOptimization
from metricflow.dataset.convert_semantic_model import SemanticModelToDataSetConverter
from metricflow.engine.metricflow_engine import MetricFlowEngine, MetricFlowQueryRequest
from metricflow.plan_conversion.to_sql_plan.dataflow_to_sql import DataflowToSqlPlanConverter
from metricflow.plan_conversion.to_sql_plan.dataflow_to_subquery import DataflowNodeToSqlSubqueryVisitor
from metricflow.protocols.sql_client import SqlEngine
from metricflow.sql.optimizer.optimization_levels import SqlOptimizationLevel
from metricflow.sql.render.postgres import PostgresSQLSqlPlanRenderer
from metricflow_semantic_interfaces.test_utils import as_datetime
from tests_metricflow.fixtures.sql_clients.ddl_sql_client import SqlClientWithDDLMethods

logger = logging.getLogger(__name__)

_MANIFEST_DIRECTORY = pathlib.Path(__file__).parent / "top_bucket_manifest"
_SETUP_ID_START = 10000
_ALL = frozenset(DataflowPlanOptimization.all_optimizations())
_FACT = "s.fork_tb_sales_lines"
_FLAG = "vendor__top_n_other"
_RANKING = "Order By ['vendor__sales', 'vendor'] Limit"
_MERGED_READ = "Aggregate Inputs for Simple Metrics, filters merged"

# The render service's where-filters: the scope's locations and the range's two days, each a bound placeholder.
_SCOPE = "{{ Entity('location') }} = ANY(CAST(:abp_scope_location_ids AS UUID[]))"
_FROM = "{{ TimeDimension('metric_time', 'day') }} >= CAST(:abp_from__day AS DATE)"
_TO = "{{ TimeDimension('metric_time', 'day') }} <= CAST(:abp_to__day AS DATE)"
_SERVICE_WHERE = (_SCOPE, _FROM, _TO)
_PLACEHOLDERS = (":abp_scope_location_ids", ":abp_from__day", ":abp_to__day")
# A filter on the ranking alone, as a neutral member is left out of today's ranked request.
_RANKING_ONLY = "{{ Dimension('line__channel') }} <> 'neutral'"


class _Engine:
    """The objects a test needs to build and render a plan over `top_bucket_manifest/`."""

    def __init__(self) -> None:
        manifest = mf_load_manifest_from_yaml_directory(_MANIFEST_DIRECTORY, template_mapping={"source_schema": "s"})
        self.lookup = SemanticManifestLookup(manifest)
        self.resolver = DunderColumnAssociationResolver()
        converter = SemanticModelToDataSetConverter(
            column_association_resolver=self.resolver, manifest_lookup=self.lookup
        )
        data_sets = [
            converter.create_sql_source_data_set(reference)
            for reference in sorted(
                self.lookup.semantic_model_lookup.model_reference_to_model, key=lambda r: r.semantic_model_name
            )
        ]
        self.source_node_builder = SourceNodeBuilder(self.resolver, self.lookup)
        self.source_node_set = self.source_node_builder.create_from_data_sets(data_sets)
        self.node_output_resolver = DataflowNodeToSqlSubqueryVisitor(
            column_association_resolver=self.resolver, semantic_manifest_lookup=self.lookup
        )
        self.node_output_resolver.cache_output_data_sets(self.source_node_set.all_nodes)
        self.query_parser = MetricFlowQueryParser(semantic_manifest_lookup=self.lookup)
        self.to_sql = DataflowToSqlPlanConverter(
            column_association_resolver=self.resolver, semantic_manifest_lookup=self.lookup
        )

    def plan(
        self,
        metric_names: Sequence[str],
        top: Optional[TopBucketParameter],
        where: Sequence[str] = _SERVICE_WHERE,
        optimizations: FrozenSet[DataflowPlanOptimization] = _ALL,
        time_constraint: Optional[Tuple[datetime.datetime, datetime.datetime]] = None,
    ) -> DataflowPlan:
        """One plan grouped by vendor, built with a new builder."""
        query_spec = self.query_parser.parse_and_validate_query(
            metric_names=metric_names,
            group_by_names=("vendor",),
            where_constraint_strs=where or None,
            time_constraint_start=time_constraint[0] if time_constraint else None,
            time_constraint_end=time_constraint[1] if time_constraint else None,
            top=top,
        ).query_spec
        builder = DataflowPlanBuilder(
            source_node_set=self.source_node_set,
            semantic_manifest_lookup=self.lookup,
            node_output_resolver=self.node_output_resolver.copy(),
            column_association_resolver=self.resolver,
            source_node_builder=self.source_node_builder,
        )
        return builder.build_plan(query_spec, optimizations=optimizations)

    def render(
        self,
        metric_names: Sequence[str],
        top: Optional[TopBucketParameter] = None,
        where: Sequence[str] = _SERVICE_WHERE,
        optimizations: FrozenSet[DataflowPlanOptimization] = _ALL,
        time_constraint: Optional[Tuple[datetime.datetime, datetime.datetime]] = None,
    ) -> str:
        """One render with a new builder, numbered from 0 as each of an embedding service's renders is, at O5."""
        with SequentialIdGenerator.id_number_space(0):
            plan = self.plan(metric_names, top, where, optimizations, time_constraint)
            sql_plan = self.to_sql.convert_to_sql_plan(
                sql_engine_type=SqlEngine.POSTGRES,
                dataflow_plan_node=plan.sink_node,
                optimization_level=SqlOptimizationLevel.O5,
                sql_query_plan_id=DagId.from_str("plan0"),
            ).sql_plan
            return PostgresSQLSqlPlanRenderer().render_sql_plan(sql_plan).sql


@pytest.fixture(scope="module")
def engine() -> Iterator[_Engine]:  # noqa: D103
    with SequentialIdGenerator.id_number_space(_SETUP_ID_START):
        yield _Engine()


def _top(n: int = 4, ranking_where: Tuple[str, ...] = ()) -> TopBucketParameter:
    return TopBucketParameter(metric="sales", entity="vendor", n=n, ranking_where=ranking_where)


def _nodes(plan: DataflowPlan) -> List[DataflowPlanNode]:
    seen: Dict[int, DataflowPlanNode] = {}
    stack: List[DataflowPlanNode] = [plan.sink_node]
    while stack:
        node = stack.pop()
        if id(node) not in seen:
            seen[id(node)] = node
            stack.extend(node.parent_nodes)
    return list(seen.values())


def _fact_reads(sql: str) -> int:
    """How many times the statement scans the fact.

    The fact is named in one row-level CTE, which the fork renders `NOT MATERIALIZED`, so Postgres inlines it at each
    reference and scans the fact once per reference. Otherwise each `FROM <fact>` is a scan.
    """
    ctes = re.findall(r"(\w+_cte) AS NOT MATERIALIZED \(\n(?:(?!\n\)).)*?FROM " + re.escape(_FACT), sql, re.S)
    if not ctes:
        return sql.count(f"FROM {_FACT}")
    assert sql.count(f"FROM {_FACT}") == 1, "one row-level CTE over the fact"
    (cte,) = ctes
    # A CTE read by other row-level CTEs only (the twin's read under the metric-time CTE) is counted where they are.
    readers = re.findall(r"(\w+_cte) AS NOT MATERIALIZED \(\n(?:(?!\n\)).)*?FROM " + cte + r"\b", sql, re.S)
    return sql.count(f"FROM {cte}") - len(readers) + sum(sql.count(f"FROM {reader}") for reader in readers)


# ── 1. It renders, and the scans don't multiply ───────────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "metric_names",
    (
        ("sales",),
        ("sales", "units"),
        ("average_price",),
        ("customers",),
        ("sales", "sales_ly"),
        ("web_sales", "store_sales"),
    ),
    ids=("sum", "two_sums", "ratio", "distinct_count", "sum_and_twin", "filter_merged"),
)
def test_a_top_n_renders_valid_postgres(engine: _Engine, metric_names: Sequence[str]) -> None:
    """Every shape parses as Postgres, and groups by the bucketed vendor and the flag."""
    sql = engine.render(metric_names, _top())
    sqlglot.parse_one(sql.replace(":abp_", "abp_"), read="postgres")  # A placeholder is no Postgres syntax.
    assert "Bucket the Top N" in sql
    assert re.search(r"GROUP BY\n\s+(COALESCE\(\w+\.)?vendor\b", sql)
    assert _FLAG in sql.rsplit("GROUP BY", 1)[1], "the flag is the last GROUP BY's key"


def test_two_metrics_on_one_fact_merge_into_one_main_read(engine: _Engine) -> None:
    """`sales` and `units` read the fact once beside the ranking's read: two scans, one main aggregation."""
    sql = engine.render(("sales", "units"), _top())
    assert _fact_reads(sql) == 2
    assert sql.count("SUM(__sales) AS sales") == 1 and sql.count("SUM(__units) AS units") == 1
    assert "FULL OUTER JOIN" not in sql


def test_one_branch_inlines_the_ranking(engine: _Engine) -> None:
    """Read by one branch, the ranking is a subquery under the join."""
    sql = engine.render(("sales", "units"), _top())
    assert re.search(r"LEFT OUTER JOIN \(\n\s+-- Constrain Output with WHERE", sql)
    assert "ORDER BY vendor__sales DESC NULLS LAST, vendor\n" in sql
    assert "obl_" not in sql


def test_two_branches_read_one_materialized_ranking(engine: _Engine) -> None:
    """A sum and its last-year twin are two branches: one ranking, a materialized CTE both join."""
    sql = engine.render(("sales", "sales_ly"), _top())
    (cte,) = re.findall(r"(obl_\d+_cte) AS \(", sql)
    assert f"{cte} AS NOT MATERIALIZED" not in sql
    assert sql.count(f"LEFT OUTER JOIN\n        {cte}\n") == 2
    assert sql.count("ORDER BY vendor__sales DESC NULLS LAST") == 1
    # The ranking's scan, this year's and the twin's.
    assert _fact_reads(sql) == 3


def test_the_branch_combiner_takes_the_mid_plan_order_by_limit(engine: _Engine) -> None:
    """With the source-scan optimizer on, two sums share one aggregation over one join of the ranking.

    Upstream's combiner refused a mid-plan `OrderByLimitNode`; routed to its default handler, it combines the two
    branches through the shared ranking node. Planned without the filter merge, which would otherwise fold the two
    uncombined branches into one merged read and hide the combiner's refusal.
    """
    plan = engine.plan(("sales", "units"), _top(), optimizations=_ALL - {DataflowPlanOptimization.FILTER_MERGE})
    buckets = [node for node in _nodes(plan) if isinstance(node, TopBucketNode)]
    rankings = [node for node in _nodes(plan) if isinstance(node, OrderByLimitNode)]
    assert len(buckets) == 1
    assert len(rankings) == 1


def test_the_filter_merge_folds_bucketed_branches(engine: _Engine) -> None:
    """Two metrics that differ by their filters fold into one read, the bucket over the merged rows."""
    sql = engine.render(("web_sales", "store_sales"), _top())
    assert _MERGED_READ in sql
    merged = sql.split(_MERGED_READ, 1)[1]
    assert merged.index("SUM(CASE WHEN (line__channel = 'web')") < merged.index("Bucket the Top N")
    assert _fact_reads(sql) == 2


# ── 3. Filters and dates reach the ranking ────────────────────────────────────────────────────────────────────────


def test_the_requests_filters_reach_the_ranking(engine: _Engine) -> None:
    """The ranking is re-parsed with the request's where strings: each placeholder is in both reads, once each."""
    plan = engine.plan(("sales", "units"), _top(ranking_where=(_RANKING_ONLY,)))
    (ranking,) = [node for node in _nodes(plan) if isinstance(node, OrderByLimitNode)]
    ranking_where = " ".join(
        spec.where_sql
        for node in _nodes(DataflowPlan(sink_nodes=[ranking]))
        if isinstance(node, WhereFilterNode)
        for spec in node.filter_specs
    )
    for placeholder in _PLACEHOLDERS:
        assert placeholder in ranking_where

    sql = engine.render(("sales", "units"), _top(ranking_where=(_RANKING_ONLY,)))
    ranking_sql, main_sql = _split_ranking(sql)
    for placeholder in _PLACEHOLDERS:
        assert placeholder in ranking_sql
        assert placeholder in main_sql
    # The ranking's own filter ranks only: the main read keeps every channel.
    assert "line__channel <> 'neutral'" in ranking_sql
    assert "line__channel <> 'neutral'" not in main_sql


def test_the_requests_time_constraint_reaches_the_ranking(engine: _Engine) -> None:
    """A request's time constraint bounds the ranking's read as it bounds the main read."""
    sql = engine.render(
        ("sales",),
        _top(),
        where=(_SCOPE,),
        time_constraint=(as_datetime("2024-01-01"), as_datetime("2024-01-31")),
    )
    # MetricFlow pushes the constraint into the fact's read, the one CTE both reads take their rows from.
    (cte,) = re.findall(r"(\w+_cte) AS NOT MATERIALIZED \(", sql)
    cte_sql = sql.split(f"{cte} AS NOT MATERIALIZED (", 1)[1].split("\n)\n", 1)[0]
    assert "WHERE DATE_TRUNC('day', ds) BETWEEN '2024-01-01' AND '2024-01-31'" in cte_sql
    ranking_sql, main_sql = _split_ranking(sql)
    assert f"FROM {cte}" in ranking_sql
    assert f"FROM {cte}" in main_sql


def _split_ranking(sql: str) -> Tuple[str, str]:
    """The ranking's subquery, and the statement without it, for a request whose one branch inlines the ranking."""
    start = sql.index("LEFT OUTER JOIN (\n")
    end = sql.index(") subq_", sql.index("\n      LIMIT ", start))
    assert _RANKING in sql[start:end]
    return sql[start:end], sql[:start] + sql[end:]


# ── 4. How Other is marked ────────────────────────────────────────────────────────────────────────────────────────


def test_other_is_marked_by_a_flag_through_the_selector_and_the_aggregate(engine: _Engine) -> None:
    """The flag is `<rank> IS NULL`, kept by the selector before the aggregation, a GROUP BY key and an output column.

    Other's key is NULL, as a member's whose own key is NULL: the flag tells them apart, and the combine joins the
    vendor NULL-safe where the flag is a key, so Other's row is one row across branches.
    """
    sql = engine.render(("sales", "sales_ly"), _top())
    assert f"vendor__sales IS NULL AS {_FLAG}" in sql
    assert f"Select: ['__sales', '{_FLAG}', 'vendor']" in sql
    assert re.search(r"GROUP BY\n\s+vendor\n\s+, " + _FLAG, sql)
    assert f"COALESCE(subq_15.{_FLAG}, subq_25.{_FLAG}) AS {_FLAG}" in sql
    assert "(subq_15.vendor IS NULL) AND (subq_25.vendor IS NULL)" in sql
    # The ranking joins NULL-safe, so a member whose key is NULL meets its own ranking row.
    assert "(sma_10001_cte.vendor IS NULL) AND (obl_1_cte.vendor IS NULL)" in sql


def test_a_request_without_a_top_n_is_unchanged(engine: _Engine) -> None:
    """No ranking, no bucket, no flag: the plan is built as before."""
    sql = engine.render(("sales", "sales_ly"))
    assert "Bucket the Top N" not in sql and _FLAG not in sql and "ORDER BY" not in sql
    assert "IS NULL" not in sql, "no NULL-safe join without a top N's flag"


# ── 2. Other is correct (executed) ────────────────────────────────────────────────────────────────────────────────

# (line, vendor, location, customer, day, last year's figure for, channel, amount, units). The range is January 2024.
# Ranked by `sales` over the range, N=4: the line that names no vendor (100), v1 (80), v2 (60), then v3 and v4 tied at
# 20, v3 first by its key. v5 has units and no amount: its `sales` is NULL. v6 sold 500 the year before the range,
# which a ranking over all time would put first. Customer c1 bought from v4 and v5, both in Other, and c3 from v3 and,
# last year, v4.
_LINES = (
    (1, None, "L1", "c9", "2024-01-02", None, "web", 100, 4),
    (2, "v1", "L1", "c1", "2024-01-02", None, "web", 50, 5),
    (3, "v1", "L2", "c2", "2024-01-03", None, "store", 30, 3),
    (4, "v2", "L1", "c2", "2024-01-04", None, "store", 60, 6),
    (5, "v3", "L2", "c3", "2024-01-05", None, "web", 20, 2),
    (6, "v4", "L1", "c1", "2024-01-05", None, "web", 20, 1),
    (7, "v5", "L2", "c1", "2024-01-06", None, "store", None, 7),
    (8, "v6", "L2", "c4", "2024-01-07", None, "web", 5, 1),
    (9, "v6", "L1", "c5", "2023-01-07", "2024-01-07", "web", 500, 50),
    (10, "v1", "L1", "c1", "2023-01-02", "2024-01-02", "web", 40, 4),
    (11, "v4", "L2", "c3", "2023-01-05", "2024-01-05", "store", 15, 1),
)
_RANGE = ("{{ TimeDimension('metric_time', 'day') }} >= '2024-01-01'",)

_Row = Dict[str, Optional[float]]


@pytest.fixture
def executing_sql_client(request: FixtureRequest) -> SqlClientWithDDLMethods:
    """Upstream's session SQL client, which can also run DDL. Skips under `--noconftest`, which leaves it out."""
    if request.config.getoption("noconftest"):
        pytest.skip("Executes queries, so it needs upstream's `ddl_sql_client` fixture, left out by `--noconftest`.")
    return request.getfixturevalue("ddl_sql_client")


@pytest.fixture
def rows_engine(request: FixtureRequest, executing_sql_client: SqlClientWithDDLMethods) -> Iterator[MetricFlowEngine]:
    """An engine over `top_bucket_manifest/` and the lines above, in a schema of the test's own, dropped after it."""
    configuration: MetricFlowTestConfiguration = request.getfixturevalue("mf_test_configuration")
    schema_name = f"{configuration.mf_system_schema}_fork_tb"
    executing_sql_client.create_schema(schema_name)

    def text(value: Optional[str]) -> str:
        return "NULL" if value is None else f"'{value}'"

    def day(value: Optional[str]) -> str:
        return "NULL" if value is None else f"CAST('{value}' AS TIMESTAMP)"

    try:
        tables = {
            "fork_tb_sales_lines": (
                "line_id INTEGER, vendor_id VARCHAR, location_id VARCHAR, customer_id VARCHAR, ds TIMESTAMP,"
                " ly_for_ds TIMESTAMP, channel VARCHAR, amount INTEGER, units INTEGER",
                tuple(
                    f"{line}, {text(vendor)}, {text(location)}, {text(customer)}, {day(ds)}, {day(ly)},"
                    f" {text(channel)}, {'NULL' if amount is None else amount}, {units}"
                    for line, vendor, location, customer, ds, ly, channel, amount, units in _LINES
                ),
            ),
            "fork_tb_vendors": ("vendor_id VARCHAR, vendor_name VARCHAR", ("'v1', 'One'", "'v2', 'Two'")),
            "fork_tb_time_spine": (
                "ds TIMESTAMP",
                tuple(
                    f"CAST('{(datetime.date(2023, 1, 1) + datetime.timedelta(days=offset)).isoformat()}' AS TIMESTAMP)"
                    for offset in range(800)
                ),
            ),
        }
        for table, (columns, rows) in tables.items():
            executing_sql_client.execute(f"DROP TABLE IF EXISTS {schema_name}.{table}")
            executing_sql_client.execute(f"CREATE TABLE {schema_name}.{table} ({columns})")
            executing_sql_client.execute(
                f"INSERT INTO {schema_name}.{table} VALUES {', '.join(f'({row})' for row in rows)}"
            )
        manifest = mf_load_manifest_from_yaml_directory(
            _MANIFEST_DIRECTORY, template_mapping={"source_schema": schema_name}
        )
        yield MetricFlowEngine(
            semantic_manifest_lookup=SemanticManifestLookup(manifest),
            sql_client=executing_sql_client,
            column_association_resolver=DunderColumnAssociationResolver(),
            time_source=ConfigurableTimeSource(as_datetime("2024-01-01")),
        )
    finally:
        executing_sql_client.drop_schema(schema_name, cascade=True)


def _query(
    engine: MetricFlowEngine,
    metric_names: Sequence[str],
    group_by_names: Sequence[str],
    where: Sequence[str],
    top: Optional[TopBucketParameter] = None,
    order_by_names: Sequence[str] = (),
    limit: Optional[int] = None,
) -> List[Dict[str, object]]:
    request = MetricFlowQueryRequest.create(
        metric_names=metric_names,
        group_by_names=group_by_names,
        where_constraints=list(where),
        order_by_names=list(order_by_names) or None,
        limit=limit,
        dataflow_plan_optimizations=set(_ALL),
        top=top,
    )
    result = engine.query(request).result_df
    assert result is not None
    return [{name: row[result.column_name_index(name)] for name in result.column_names} for row in result.rows]


def _values(row: Dict[str, object], metric_names: Sequence[str]) -> _Row:
    return {name: None if row[name] is None else float(str(row[name])) for name in metric_names}


def _two_rounds(
    engine: MetricFlowEngine, metric_names: Sequence[str], n: int
) -> Tuple[Dict[Optional[str], _Row], _Row]:
    """Today's read: round 1 ranks the vendors, round 2 reads each shown one and Other as `not in` the shown keys.

    The shown rows are the ranked rows with a value (`rankedRows`), so a vendor whose `sales` is NULL is in Other.
    Other admits a line that names no vendor unless that member is shown.
    """
    ranked = _query(engine, ["sales"], ["vendor"], _RANGE, order_by_names=["-sales", "vendor"], limit=n)
    shown = [row["vendor"] for row in ranked if row["sales"] is not None]
    by_vendor = {
        row["vendor"]: _values(row, metric_names) for row in _query(engine, metric_names, ["vendor"], _RANGE)
    }
    members = {vendor: by_vendor[vendor] for vendor in shown}
    keys = ", ".join(f"'{vendor}'" for vendor in shown if vendor is not None)
    not_in = f"{{{{ Entity('vendor') }}}} NOT IN ({keys})" if keys else "1 = 1"
    null_clause = (
        f"{{{{ Entity('vendor') }}}} IS NOT NULL" if None in shown else f"{{{{ Entity('vendor') }}}} IS NULL"
    )
    where = _RANGE + (f"({not_in}) AND {null_clause}" if None in shown else f"({not_in}) OR {null_clause}",)
    (other_row,) = _query(engine, metric_names, [], where)
    return members, _values(other_row, metric_names)


def _bucketed(
    engine: MetricFlowEngine, metric_names: Sequence[str], n: int
) -> Tuple[Dict[Optional[str], _Row], _Row]:
    rows = _query(engine, metric_names, ["vendor"], _RANGE, top=_top(n))
    members = {row["vendor"]: _values(row, metric_names) for row in rows if not row[_FLAG]}
    (other,) = [_values(row, metric_names) for row in rows if row[_FLAG]]
    assert len(members) + 1 == len(rows), "one row per member, and one Other"
    return members, other


@pytest.mark.parametrize(
    ("metric_names", "n", "expected_other"),
    (
        (("sales",), 4, {"sales": 25.0}),
        (("average_price",), 4, {"average_price": 25.0 / 9.0}),
        (("customers",), 4, {"customers": 2.0}),
        (("sales", "sales_ly"), 4, {"sales": 25.0, "sales_ly": 515.0}),
        (("sales", "units"), 7, {"sales": None, "units": 7.0}),
    ),
    ids=("sum", "ratio", "distinct_count", "last_year_twin", "null_ranking_metric"),
)
def test_other_equals_a_not_in_read_of_the_same_rows(
    rows_engine: MetricFlowEngine, metric_names: Sequence[str], n: int, expected_other: _Row
) -> None:
    """The bucketed statement's members and Other equal today's two rounds, executed.

    N=4 ties v3 and v4 at the 4th place: v3 ranks, v4 is Other's, on both reads. N=7 reaches v5, whose `sales` is
    NULL: it ranks last and is no member, so Other is v5 alone.
    """
    members, other = _bucketed(rows_engine, metric_names, n)
    expected_members, not_in_other = _two_rounds(rows_engine, metric_names, n)
    assert other == not_in_other == expected_other
    assert members == expected_members
    if n == 4:
        assert set(members) == {None, "v1", "v2", "v3"}, "the NULL-key member and the tie's first"
