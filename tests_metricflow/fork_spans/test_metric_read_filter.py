"""FORK: a request may carry a filter on one metric's read, which MetricFlow applies to that read alone.

`MetricFlowQueryRequest.metric_read_filters` (`metricflow_semantics/query/metric_read_filter.py`) carries entries. Each
adds filter templates to a read of metric M, optionally limited to M read as an input of parent P and to reads under
one requested metric (its scope), or goes onto a simple metric's own filter instead. The claims checked here:

- An entry on (M, P) filters M's read under P alone, and renders the same SQL as a manifest copy whose P carries that
  filter on M in YAML.
- An own entry filters a simple metric wherever it is read, and renders the same SQL as a copy whose metric carries
  the filter in YAML.
- A scoped reading of a metric under an alias, beside the same metric unscoped, keeps each one's derived members
  apart (`MetricSpec.scope`): it returns the rows a manifest copy of the custom metric returns, and the base's rows
  are the unfiltered ones.
- One derived input read under two scopes with the same sources (a custom metric's last year beside its change) is
  computed once per scope, never twice in one node under one column name (`node_consolidator.py`).
- A requested metric scoped to itself stays apart from the same metric read as another requested metric's input
  outside the scope, in either order.
- The duplicate-metric rule counts (name, alias) pairs in every request. Without entries, a metric beside itself
  under an alias is one read of its fact, renamed twice.
- An entry that cannot apply as written is refused by name; the depth-first planner refuses a request carrying any.
- So is an entry that reaches no read, or reaches only reads it does not apply to: a cumulative or conversion
  metric's input, a conversion metric's conversion input for an own entry, or a metric read as a group-by metric.
- Ordering by a reading evaluated under its alias orders by that alias; ordering by a metric's bare name when it is
  output only under several aliases is refused, naming them.
- A builder that planned a request with entries plans the same request without them as a fresh builder does.

Each query runs through `MetricFlowEngine.explain` with a stub SQL client, and renders Postgres SQL with every
dataflow optimization on, as the render service runs it, and with the passthrough planner alone; a request without
entries also runs with upstream's default optimizations. No select in it may name a column twice. Rows are read by
running that SQL on SQLite over a small table, so the module needs no database.
"""

from __future__ import annotations

import copy
import datetime
import pathlib
import sqlite3
from typing import Dict, Iterator, List, Optional, Sequence, Tuple

import pytest
from metricflow_semantics.dag.sequential_id import SequentialIdGenerator
from metricflow_semantics.errors.error_classes import InvalidQueryException
from metricflow_semantics.model.semantic_manifest_lookup import SemanticManifestLookup
from metricflow_semantics.query.metric_read_filter import MetricReadFilter
from metricflow_semantics.specs.query_param_implementations import MetricParameter, OrderByParameter
from metricflow_semantics.test_helpers.manifest_helpers import mf_load_manifest_from_yaml_directory

from metricflow.dataflow.dataflow_plan import DataflowPlanNode
from metricflow.dataflow.nodes.alias_specs import AliasSpecsNode
from metricflow.dataflow.optimizer.dataflow_optimizer_factory import DataflowPlanOptimization
from metricflow.engine.metricflow_engine import MetricFlowEngine, MetricFlowQueryRequest
from metricflow.protocols.sql_client import SqlEngine
from metricflow.sql.render.postgres import PostgresSQLSqlPlanRenderer
from metricflow.sql.sql_plan import SqlPlan
from metricflow.sql.sql_select_node import SqlSelectStatementNode
from metricflow.sql.sql_table_node import SqlTableNode
from metricflow_semantic_interfaces.implementations.filters.where_filter import (
    PydanticWhereFilter,
    PydanticWhereFilterIntersection,
)
from metricflow_semantic_interfaces.implementations.semantic_manifest import PydanticSemanticManifest

_MANIFEST_DIRECTORY = pathlib.Path(__file__).parent / "read_filter_manifest"
_STORE = "{{ Dimension('ticket_id__channel') }} = 'store'"
_STORE_SQL = "ticket_id__channel = 'store'"
_WHERE = ("{{ TimeDimension('metric_time', 'day') }} >= '2020-01-01'",)
_ALL = frozenset(DataflowPlanOptimization.all_optimizations())
_PASSTHROUGH_ONLY = frozenset({DataflowPlanOptimization.PASSTHROUGH_METRIC_EVALUATION})
_DEFAULT = frozenset(DataflowPlanOptimization.enabled_optimizations())
_OPTIMIZATIONS = pytest.mark.parametrize("optimizations", (_ALL, _PASSTHROUGH_ONLY), ids=("all", "passthrough_only"))
_GROUP_BYS = pytest.mark.parametrize(
    ("group_by_names", "where"), ((["ticket_id__region"], ()), (["metric_time__day"], _WHERE)), ids=("region", "day")
)

# (ticket_id, ds, ly_for_date, net_amount, units, net_amount_ly, units_ly, channel, region)
_TICKETS = (
    (1, "2025-01-01", "2026-01-01", 10, 1, 8, 1, "store", "east"),
    (2, "2025-01-02", "2026-01-02", 20, 2, 25, 2, "web", "east"),
    (3, "2025-01-03", "2026-01-03", 30, 3, 20, 2, "store", "east"),
    (4, "2025-02-01", "2026-02-01", 9, 1, 5, 1, "store", "west"),
    (5, "2025-02-02", "2026-02-02", 40, 4, 50, 5, "web", "west"),
)


class _StubSqlClient:
    """The two attributes `MetricFlowEngine.explain` reads from its client: it renders, it never executes."""

    sql_engine_type = SqlEngine.POSTGRES
    sql_plan_renderer = PostgresSQLSqlPlanRenderer()


def _manifest() -> PydanticSemanticManifest:
    return mf_load_manifest_from_yaml_directory(_MANIFEST_DIRECTORY, template_mapping={"source_schema": "s"})


def _store_filter() -> PydanticWhereFilterIntersection:
    return PydanticWhereFilterIntersection(where_filters=[PydanticWhereFilter(where_sql_template=_STORE)])


def _with_input_filter(manifest: PydanticSemanticManifest, parent: str, input_name: str) -> PydanticSemanticManifest:
    """A copy of the manifest whose `parent` carries the store filter on its input `input_name`, in YAML."""
    manifest_copy = copy.deepcopy(manifest)
    metric = next(metric for metric in manifest_copy.metrics if metric.name == parent)
    inputs = list(metric.type_params.metrics or ()) + [
        metric_input
        for metric_input in (metric.type_params.numerator, metric.type_params.denominator)
        if metric_input is not None
    ]
    for metric_input in inputs:
        if metric_input.name == input_name:
            metric_input.filter = _store_filter()
    return manifest_copy


def _with_own_filter(manifest: PydanticSemanticManifest, metric_name: str) -> PydanticSemanticManifest:
    """A copy of the manifest whose `metric_name` carries the store filter as its own filter, in YAML."""
    manifest_copy = copy.deepcopy(manifest)
    metric = next(metric for metric in manifest_copy.metrics if metric.name == metric_name)
    metric.filter = _store_filter()
    return manifest_copy


def _engine(manifest: PydanticSemanticManifest) -> MetricFlowEngine:
    with SequentialIdGenerator.id_number_space(0):
        return MetricFlowEngine(
            semantic_manifest_lookup=SemanticManifestLookup(manifest),
            sql_client=_StubSqlClient(),  # type: ignore[arg-type]
            consistent_id_enumeration=True,
        )


@pytest.fixture(scope="module")
def base_engine() -> Iterator[MetricFlowEngine]:  # noqa: D103
    yield _engine(_manifest())


def _sql(
    engine: MetricFlowEngine,
    metrics: Sequence[MetricParameter],
    group_by_names: Sequence[str],
    optimizations: frozenset[DataflowPlanOptimization],
    metric_read_filters: Sequence[MetricReadFilter] = (),
    where: Sequence[str] = (),
    order_by: Optional[Sequence[OrderByParameter]] = None,
    time_range: Optional[Tuple[datetime.datetime, datetime.datetime]] = None,
) -> str:
    return _sql_and_plan(
        engine, metrics, group_by_names, optimizations, metric_read_filters, where, order_by, time_range
    )[0]


def _sql_and_plan(
    engine: MetricFlowEngine,
    metrics: Sequence[MetricParameter],
    group_by_names: Sequence[str],
    optimizations: frozenset[DataflowPlanOptimization],
    metric_read_filters: Sequence[MetricReadFilter] = (),
    where: Sequence[str] = (),
    order_by: Optional[Sequence[OrderByParameter]] = None,
    time_range: Optional[Tuple[datetime.datetime, datetime.datetime]] = None,
) -> Tuple[str, SqlPlan]:
    """The rendered SQL, as `_sql` returns it, and the SQL plan it renders from."""
    request = MetricFlowQueryRequest.create(
        metrics=metrics,
        group_by_names=group_by_names,
        where_constraints=where or None,
        order_by=order_by,
        time_constraint_start=time_range[0] if time_range is not None else None,
        time_constraint_end=time_range[1] if time_range is not None else None,
        dataflow_plan_optimizations=set(optimizations),
        metric_read_filters=metric_read_filters,
    )
    with SequentialIdGenerator.id_number_space(0):
        explain_result = engine.explain(request)
    sql_plan = explain_result.convert_to_execution_plan_result.convert_to_sql_plan_result.sql_plan
    assert _columns_named_twice(sql_plan) == []
    return explain_result.sql_statement.sql, sql_plan


def _columns_named_twice(sql_plan: SqlPlan) -> List[str]:
    """Every column alias some select in the plan names twice: Postgres refuses to read such a column."""
    duplicates: List[str] = []
    seen: set[int] = set()
    stack = [sql_plan.render_node]
    while stack:
        node = stack.pop()
        if id(node) in seen:
            continue
        seen.add(id(node))
        stack.extend(node.parent_nodes)
        if isinstance(node, SqlSelectStatementNode):
            aliases = [column.column_alias for column in node.select_columns]
            duplicates.extend(sorted({alias for alias in aliases if aliases.count(alias) > 1}))
    return duplicates


def _fact_table_nodes(sql_plan: SqlPlan) -> int:
    """How many nodes in the plan read the fact table `s.tickets`.

    A CTE read twice still holds one such node, so a test counting reads with this also asserts the SQL has no CTE.
    """
    count = 0
    seen: set[int] = set()
    stack = [sql_plan.render_node]
    while stack:
        node = stack.pop()
        if id(node) in seen:
            continue
        seen.add(id(node))
        stack.extend(node.parent_nodes)
        if isinstance(node, SqlTableNode) and node.sql_table.sql == "s.tickets":
            count += 1
    return count


def _rows(sql: str) -> List[Dict[str, object]]:
    """The rows `sql` returns over `_TICKETS` on SQLite, each as a mapping of column name to value, in order.

    The output names each column once.
    """
    connection = sqlite3.connect(":memory:")
    try:
        connection.execute("ATTACH ':memory:' AS s")
        connection.execute(
            "CREATE TABLE s.tickets (ticket_id INT, ds DATE, ly_for_date DATE, net_amount REAL, units INT,"
            " net_amount_ly REAL, units_ly INT, channel TEXT, region TEXT)"
        )
        connection.executemany("INSERT INTO s.tickets VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", _TICKETS)
        cursor = connection.execute(sql)
        columns = [description[0] for description in cursor.description]
        assert len(columns) == len(set(columns)), columns
        return [dict(zip(columns, row)) for row in cursor.fetchall()]
    finally:
        connection.close()


def _metrics(*names: str) -> Tuple[MetricParameter, ...]:
    return tuple(MetricParameter(name) for name in names)


@_OPTIMIZATIONS
@_GROUP_BYS
def test_an_input_filter_applies_under_one_parent_only(
    base_engine: MetricFlowEngine,
    optimizations: frozenset[DataflowPlanOptimization],
    group_by_names: Sequence[str],
    where: Sequence[str],
) -> None:
    """`sales` read by `sales_vs_ly` is narrowed to the store channel; read by `sales_per_unit`, it is not.

    It renders byte for byte as the manifest copy whose `sales_vs_ly` carries the filter on `sales` in YAML, as the
    render service's sided-binding copies do today.
    """
    metrics = _metrics("sales_per_unit", "sales_vs_ly")
    entry = MetricReadFilter.create("sales", [_STORE], parent="sales_vs_ly")

    sql = _sql(base_engine, metrics, group_by_names, optimizations, [entry], where)
    copy_engine = _engine(_with_input_filter(_manifest(), "sales_vs_ly", "sales"))
    copy_sql = _sql(copy_engine, metrics, group_by_names, optimizations, (), where)
    unfiltered_sql = _sql(base_engine, metrics, group_by_names, optimizations, (), where)

    assert sql == copy_sql
    assert _STORE_SQL in sql and _STORE_SQL not in unfiltered_sql


@_OPTIMIZATIONS
def test_an_input_filter_narrows_only_its_parents_rows(
    base_engine: MetricFlowEngine, optimizations: frozenset[DataflowPlanOptimization]
) -> None:
    """On the rows: `sales_vs_ly` reads store sales only, and `sales_per_unit` all sales."""
    entry = MetricReadFilter.create("sales", [_STORE], parent="sales_vs_ly")
    metrics = _metrics("sales_per_unit", "sales_vs_ly")
    rows = _rows(_sql(base_engine, metrics, ["ticket_id__region"], optimizations, [entry]))

    assert {row["ticket_id__region"]: (row["sales_per_unit"], row["sales_vs_ly"]) for row in rows} == {
        # east: all sales 60 over 6 units; store sales 40 against all of last year's 53.
        "east": (10.0, -13.0),
        # west: all sales 49 over 5 units; store sales 9 against 55.
        "west": (9.8, -46.0),
    }


@_OPTIMIZATIONS
@_GROUP_BYS
def test_an_own_filter_applies_wherever_its_metric_is_read(
    base_engine: MetricFlowEngine,
    optimizations: frozenset[DataflowPlanOptimization],
    group_by_names: Sequence[str],
    where: Sequence[str],
) -> None:
    """`units` with an own entry is narrowed requested directly, in `sales_per_unit` and in `units_vs_ly`.

    It renders byte for byte as the manifest copy whose `units` carries the filter as its own, as the render service's
    budget-binding copies do today.
    """
    metrics = _metrics("units", "sales_per_unit", "units_vs_ly")
    entry = MetricReadFilter.create("units", [_STORE], own=True)

    sql = _sql(base_engine, metrics, group_by_names, optimizations, [entry], where)
    copy_sql = _sql(_engine(_with_own_filter(_manifest(), "units")), metrics, group_by_names, optimizations, (), where)

    assert sql == copy_sql
    assert _STORE_SQL in sql


@_OPTIMIZATIONS
def test_a_scoped_reading_keeps_its_derived_members_apart_from_the_base(
    base_engine: MetricFlowEngine, optimizations: frozenset[DataflowPlanOptimization]
) -> None:
    """`sales_growth` read as `store_growth` with store entries scoped to it, beside `sales_growth` and `sales_vs_ly`.

    `sales_vs_ly` is read under both: unscoped, and as a member of the scoped reading. Without the scope as its
    identity, the two are taken for one read, and one reading returns the other's values. The scoped reading returns
    the rows of the manifest copy of the custom metric (`store_growth` over `store_sales_vs_ly`); the base's are the
    unfiltered ones.
    """
    entries = (
        MetricReadFilter.create("sales", [_STORE], scope="store_growth"),
        MetricReadFilter.create("sales_ly", [_STORE], scope="store_growth"),
    )
    metrics = (
        MetricParameter("sales_growth"),
        MetricParameter("sales_growth", alias="store_growth"),
        MetricParameter("sales_vs_ly"),
    )
    rows = _rows(_sql(base_engine, metrics, ["ticket_id__region"], optimizations, entries))
    copy_rows = _rows(
        _sql(base_engine, _metrics("sales_growth", "store_growth", "sales_vs_ly"), ["ticket_id__region"], optimizations)
    )

    def by_region(region_rows: List[Dict[str, object]]) -> Dict[object, Dict[str, object]]:
        return {row["ticket_id__region"]: row for row in region_rows}

    assert by_region(rows) == by_region(copy_rows)
    assert by_region(rows) == {
        # east: all 60 against 53, store 40 against 28.
        "east": {"ticket_id__region": "east", "sales_growth": 7 / 53, "store_growth": 12 / 28, "sales_vs_ly": 7.0},
        # west: all 49 against 55, store 9 against 5.
        "west": {"ticket_id__region": "west", "sales_growth": -6 / 55, "store_growth": 4 / 5, "sales_vs_ly": -6.0},
    }


@_OPTIMIZATIONS
@pytest.mark.parametrize("aliased", (True, False), ids=("aliased", "bare"))
def test_one_derived_input_read_under_two_scopes_is_computed_once_per_scope(
    base_engine: MetricFlowEngine, optimizations: frozenset[DataflowPlanOptimization], aliased: bool
) -> None:
    """`sales_growth` and `growth_gap`, each with store entries on `sales_growth`'s inputs under its own scope.

    Both read the derived member `sales_vs_ly` with the same filters, so its two readings differ only by their scope
    and have the same sources: the passthrough consolidator kept only aliased metrics apart, and computed both in one
    node whose select named `sales_vs_ly` twice (Postgres: "column reference ... is ambiguous", as a custom metric's
    last year beside its change did). Each reading returns the rows it returns alone.
    """
    first, second = ("a", "b") if aliased else ("sales_growth", "growth_gap")

    def entries(*scopes: str) -> Tuple[MetricReadFilter, ...]:
        return tuple(
            MetricReadFilter.create(name, [_STORE], parent="sales_growth", scope=scope)
            for scope in scopes
            for name in ("sales_vs_ly", "sales_ly")
        )

    def parameter(name: str, scope: str) -> MetricParameter:
        return MetricParameter(name, alias=scope) if aliased else MetricParameter(name)

    both = (parameter("sales_growth", first), parameter("growth_gap", second))
    rows = _rows(_sql(base_engine, both, ["ticket_id__region"], optimizations, entries(first, second)))
    alone = [
        _rows(_sql(base_engine, (both[index],), ["ticket_id__region"], optimizations, entries(scope)))
        for index, scope in enumerate((first, second))
    ]
    by_region = {row["ticket_id__region"]: row for row in rows}
    for alone_rows in alone:
        for row in alone_rows:
            assert {name: by_region[row["ticket_id__region"]][name] for name in row} == row
    # Over the store tickets: east 40 against 28, west 9 against 5. `sales_per_unit` is unfiltered: 10 and 9.8.
    assert {region: row[first] for region, row in by_region.items()} == {"east": 12 / 28, "west": 4 / 5}
    assert {region: row[second] for region, row in by_region.items()} == {
        "east": pytest.approx(12 / 28 - 10),
        "west": pytest.approx(4 / 5 - 9.8),
    }


@_OPTIMIZATIONS
def test_ordering_by_a_reading_under_its_alias(
    base_engine: MetricFlowEngine, optimizations: frozenset[DataflowPlanOptimization]
) -> None:
    """Ordered by the scoped reading, by its alias, the rows come in that reading's order, not the base's."""
    entries = (
        MetricReadFilter.create("sales", [_STORE], scope="store_growth"),
        MetricReadFilter.create("sales_ly", [_STORE], scope="store_growth"),
    )
    metrics = (MetricParameter("sales_growth"), MetricParameter("sales_growth", alias="store_growth"))
    order_by = (OrderByParameter(MetricParameter("sales_growth", alias="store_growth"), descending=False),)

    sql = _sql(base_engine, metrics, ["ticket_id__region"], optimizations, entries, order_by=order_by)
    rows = _rows(sql)

    # Ascending by `store_growth`: east's 0.43 before west's 0.8, where `sales_growth` would put west first.
    assert [row["ticket_id__region"] for row in rows] == ["east", "west"]
    assert "ORDER BY store_growth" in sql


_WITH_DEFAULT = pytest.mark.parametrize(
    "optimizations", (_DEFAULT, _ALL, _PASSTHROUGH_ONLY), ids=("default", "all", "passthrough_only")
)


@_WITH_DEFAULT
def test_without_entries_a_metric_beside_itself_under_an_alias_is_one_read(
    base_engine: MetricFlowEngine, optimizations: frozenset[DataflowPlanOptimization]
) -> None:
    """Without entries, `sales` beside `sales AS other_sales` is accepted, and both columns hold the same values.

    It is one evaluation renamed twice: the SQL is one select over one read of the fact, with no CTE and no join, as
    `sales` alone is.
    """
    metrics = (MetricParameter("sales"), MetricParameter("sales", alias="other_sales"))
    sql, sql_plan = _sql_and_plan(base_engine, metrics, ["ticket_id__region"], optimizations)
    alone_sql, alone_plan = _sql_and_plan(base_engine, _metrics("sales"), ["ticket_id__region"], optimizations)

    assert {row["ticket_id__region"]: (row["sales"], row["other_sales"]) for row in _rows(sql)} == {
        "east": (60.0, 60.0),
        "west": (49.0, 49.0),
    }
    assert _fact_table_nodes(sql_plan) == _fact_table_nodes(alone_plan) == 1
    for statement in (sql, alone_sql):
        assert "WITH" not in statement and "JOIN" not in statement
        assert statement.count("SELECT") == 1 and statement.count("GROUP BY") == 1


@_WITH_DEFAULT
def test_without_entries_ordering_by_either_name_orders_the_one_reading(
    base_engine: MetricFlowEngine, optimizations: frozenset[DataflowPlanOptimization]
) -> None:
    """Ordered by `sales` or by `other_sales`, the rows come in the one order both columns share."""
    metrics = (MetricParameter("sales"), MetricParameter("sales", alias="other_sales"))
    for order_by_metric in metrics:
        for descending, regions in ((False, ["west", "east"]), (True, ["east", "west"])):
            order_by = (OrderByParameter(order_by_metric, descending=descending),)
            rows = _rows(_sql(base_engine, metrics, ["ticket_id__region"], optimizations, order_by=order_by))
            assert [row["ticket_id__region"] for row in rows] == regions


@_WITH_DEFAULT
def test_without_entries_a_metric_twice_and_one_column_name_twice_are_still_refused(
    base_engine: MetricFlowEngine, optimizations: frozenset[DataflowPlanOptimization]
) -> None:
    """`sales` twice is a duplicate metric; `sales` beside `units AS sales` is one column name twice."""
    with pytest.raises(InvalidQueryException, match="duplicate metrics"):
        _sql(base_engine, _metrics("sales", "sales"), [], optimizations)
    with pytest.raises(InvalidQueryException, match="duplicate output column names") as refusal:
        _sql(base_engine, (MetricParameter("sales"), MetricParameter("units", alias="sales")), [], optimizations)
    assert "duplicate metrics" not in str(refusal.value)


def test_the_duplicate_rule_with_entries_counts_name_alias_pairs(base_engine: MetricFlowEngine) -> None:
    """With entries, `sales` beside `sales AS store_sales` is accepted, and `sales` twice is still refused."""
    entry = MetricReadFilter.create("sales", [_STORE], scope="store_sales")
    rows = _rows(
        _sql(
            base_engine,
            (MetricParameter("sales"), MetricParameter("sales", alias="store_sales")),
            ["ticket_id__region"],
            _ALL,
            [entry],
        )
    )
    assert {row["ticket_id__region"]: (row["sales"], row["store_sales"]) for row in rows} == {
        "east": (60.0, 40.0),
        "west": (49.0, 9.0),
    }

    with pytest.raises(InvalidQueryException, match="duplicate metrics"):
        _sql(base_engine, _metrics("sales", "sales"), [], _ALL, [MetricReadFilter.create("sales", [_STORE])])


@pytest.mark.parametrize(
    ("entry", "reason"),
    (
        (MetricReadFilter.create("sales", []), "the entry on metric 'sales' carries no filter template"),
        (MetricReadFilter.create("revenue", [_STORE]), "metric 'revenue' is not in the manifest"),
        (
            MetricReadFilter.create("units", [_STORE], parent="sales_vs_ly", own=True),
            "an own-filter entry on metric 'units' cannot carry a parent or a scope",
        ),
        (
            MetricReadFilter.create("units", [_STORE], scope="units", own=True),
            "an own-filter entry on metric 'units' cannot carry a parent or a scope",
        ),
        (
            MetricReadFilter.create("sales_per_unit", [_STORE], own=True),
            "an own-filter entry needs a simple metric, and metric 'sales_per_unit' is ratio",
        ),
        (
            MetricReadFilter.create("units", [_STORE], parent="sales_vs_ly"),
            "metric 'sales_vs_ly' does not read metric 'units' as a direct input",
        ),
        (
            MetricReadFilter.create("sales", [_STORE], parent="revenue_growth"),
            "the parent 'revenue_growth' of metric 'sales' is not in the manifest",
        ),
        (
            MetricReadFilter.create("sales", [_STORE], scope="store_growth"),
            "the scope 'store_growth' of the entry on metric 'sales' is not a requested metric's output name",
        ),
    ),
    ids=(
        "no_template",
        "unknown_metric",
        "own_with_parent",
        "own_with_scope",
        "own_on_a_ratio",
        "parent_without_the_input",
        "unknown_parent",
        "unknown_scope",
    ),
)
def test_an_entry_that_cannot_apply_is_refused_by_name(
    base_engine: MetricFlowEngine, entry: MetricReadFilter, reason: str
) -> None:
    """Each entry that could not apply as written is a resolution issue naming its metric, never a silent no-op."""
    with pytest.raises(InvalidQueryException) as raised:
        _sql(base_engine, _metrics("sales_per_unit", "sales_vs_ly"), ["ticket_id__region"], _ALL, [entry])
    assert reason in str(raised.value)


def test_the_depth_first_planner_refuses_a_request_with_entries(base_engine: MetricFlowEngine) -> None:
    """Without the passthrough planner, a request carrying entries is refused, never planned without them."""
    entry = MetricReadFilter.create("sales", [_STORE], parent="sales_vs_ly")
    with pytest.raises(InvalidQueryException, match="passthrough metric-evaluation planner"):
        _sql(
            base_engine,
            _metrics("sales_vs_ly"),
            ["ticket_id__region"],
            frozenset(DataflowPlanOptimization.enabled_optimizations()),
            [entry],
        )
    # The same request without entries is planned by the depth-first planner as before.
    assert _sql(
        base_engine,
        _metrics("sales_vs_ly"),
        ["ticket_id__region"],
        frozenset(DataflowPlanOptimization.enabled_optimizations()),
    )


@_OPTIMIZATIONS
def test_entries_leave_nothing_behind_for_the_next_request(optimizations: frozenset[DataflowPlanOptimization]) -> None:
    """An engine that planned requests with entries plans the same requests without them as a fresh engine does.

    The engine keeps its plan builder and that builder's caches between requests.
    """
    metrics = _metrics("units", "sales_per_unit", "units_vs_ly", "sales_growth")
    fresh_sql = _sql(_engine(_manifest()), metrics, ["ticket_id__region"], optimizations)

    used_engine = _engine(_manifest())
    own_entry = MetricReadFilter.create("units", [_STORE], own=True)
    _sql(used_engine, metrics, ["ticket_id__region"], optimizations, [own_entry])
    _sql(
        used_engine,
        metrics,
        ["ticket_id__region"],
        optimizations,
        [MetricReadFilter.create("sales_ly", [_STORE], parent="sales_growth")],
    )

    assert _sql(used_engine, metrics, ["ticket_id__region"], optimizations) == fresh_sql


@_OPTIMIZATIONS
def test_ordering_by_name_when_only_the_aliased_reading_is_requested(
    base_engine: MetricFlowEngine, optimizations: frozenset[DataflowPlanOptimization]
) -> None:
    """Ordered by the metric's name, a request reading it only under a scoped alias orders by that reading."""
    entries = (
        MetricReadFilter.create("sales", [_STORE], scope="store_growth"),
        MetricReadFilter.create("sales_ly", [_STORE], scope="store_growth"),
    )
    request = MetricFlowQueryRequest.create(
        metrics=(MetricParameter("sales_growth", alias="store_growth"),),
        group_by_names=["ticket_id__region"],
        order_by_names=["-sales_growth"],
        dataflow_plan_optimizations=set(optimizations),
        metric_read_filters=entries,
    )
    with SequentialIdGenerator.id_number_space(0):
        explain_result = base_engine.explain(request)
    sql = explain_result.sql_statement.sql
    sql_plan = explain_result.convert_to_execution_plan_result.convert_to_sql_plan_result.sql_plan
    assert _columns_named_twice(sql_plan) == []

    assert "ORDER BY store_growth DESC" in sql
    assert [row["ticket_id__region"] for row in _rows(sql)] == ["west", "east"]


@_OPTIMIZATIONS
def test_an_unscoped_alias_beside_a_scoped_reading_of_its_metric_stays_unfiltered(
    base_engine: MetricFlowEngine, optimizations: frozenset[DataflowPlanOptimization]
) -> None:
    """`sales_growth` scoped to itself, beside `sales_growth AS all_growth` with no entry: `all_growth` is unfiltered.

    Renamed at the end, as upstream renames an alias, `all_growth` would be the scoped reading renamed; it is evaluated
    under its own alias instead.
    """
    entries = (
        MetricReadFilter.create("sales", [_STORE], scope="sales_growth"),
        MetricReadFilter.create("sales_ly", [_STORE], scope="sales_growth"),
    )
    metrics = (MetricParameter("sales_growth"), MetricParameter("sales_growth", alias="all_growth"))
    rows = _rows(_sql(base_engine, metrics, ["ticket_id__region"], optimizations, entries))

    assert {row["ticket_id__region"]: (row["sales_growth"], row["all_growth"]) for row in rows} == {
        "east": (12 / 28, 7 / 53),
        "west": (4 / 5, -6 / 55),
    }


@_OPTIMIZATIONS
def test_an_input_filter_holds_under_a_time_constraint(
    base_engine: MetricFlowEngine, optimizations: frozenset[DataflowPlanOptimization]
) -> None:
    """With the request's time range set, the entry still applies: the same SQL as the copy under the same range."""
    metrics = _metrics("sales_per_unit", "sales_vs_ly")
    time_range = (datetime.datetime(2025, 1, 1), datetime.datetime(2025, 12, 31))
    entry = MetricReadFilter.create("sales", [_STORE], parent="sales_vs_ly")

    sql = _sql(base_engine, metrics, ["metric_time__day"], optimizations, [entry], time_range=time_range)
    copy_sql = _sql(
        _engine(_with_input_filter(_manifest(), "sales_vs_ly", "sales")),
        metrics,
        ["metric_time__day"],
        optimizations,
        time_range=time_range,
    )

    assert sql == copy_sql
    assert _STORE_SQL in sql


@_OPTIMIZATIONS
def test_two_scoped_readings_with_the_same_filters_stay_two(
    base_engine: MetricFlowEngine, optimizations: frozenset[DataflowPlanOptimization]
) -> None:
    """Two readings of `sales_growth`, each scoped with the same store entries, beside the base: both read store rows.

    Their reads are alike but for the scope, so they are two queries, never one query naming a column twice.
    """
    entries = tuple(
        MetricReadFilter.create(metric_name, [_STORE], scope=scope)
        for scope in ("store_growth", "store_growth_again")
        for metric_name in ("sales", "sales_ly")
    )
    metrics = (
        MetricParameter("sales_growth"),
        MetricParameter("sales_growth", alias="store_growth"),
        MetricParameter("sales_growth", alias="store_growth_again"),
    )
    rows = _rows(_sql(base_engine, metrics, ["ticket_id__region"], optimizations, entries))

    assert {
        row["ticket_id__region"]: (row["sales_growth"], row["store_growth"], row["store_growth_again"]) for row in rows
    } == {
        "east": (7 / 53, 12 / 28, 12 / 28),
        "west": (-6 / 55, 4 / 5, 4 / 5),
    }


@_OPTIMIZATIONS
def test_a_reading_evaluated_under_its_alias_is_not_renamed(
    base_engine: MetricFlowEngine, optimizations: frozenset[DataflowPlanOptimization]
) -> None:
    """`sales_growth AS store_growth`, scoped, beside `sales_growth`: the plan renames nothing at the end.

    The scoped reading is output under its alias already. Renaming `store_growth` at the end as upstream does would
    also rename the base `sales_growth` to it, leaving two `store_growth` columns for the output to choose between.
    """
    entries = tuple(MetricReadFilter.create(name, [_STORE], scope="store_growth") for name in ("sales", "sales_ly"))
    for metrics in (
        (MetricParameter("sales_growth"), MetricParameter("sales_growth", alias="store_growth")),
        (MetricParameter("sales_growth", alias="store_growth"), MetricParameter("sales_growth")),
    ):
        request = MetricFlowQueryRequest.create(
            metrics=metrics,
            group_by_names=["ticket_id__region"],
            dataflow_plan_optimizations=set(optimizations),
            metric_read_filters=entries,
        )
        with SequentialIdGenerator.id_number_space(0):
            dataflow_plan = base_engine.explain(request).dataflow_plan

        nodes: List[DataflowPlanNode] = []
        stack: List[DataflowPlanNode] = list(dataflow_plan.sink_nodes)
        while stack:
            node = stack.pop()
            nodes.append(node)
            stack.extend(node.parent_nodes)
        assert not any(isinstance(node, AliasSpecsNode) for node in nodes)


@_OPTIMIZATIONS
def test_a_reading_whose_name_is_another_readings_scope_stays_unfiltered(
    base_engine: MetricFlowEngine, optimizations: frozenset[DataflowPlanOptimization]
) -> None:
    """`sales_vs_ly AS growth_gap` beside `sales_growth AS sales_vs_ly`, with store entries scoped to `sales_vs_ly`.

    The scope names the `sales_growth` reading's output. The `sales_vs_ly` reading, whose metric bears that name, is not
    under it: `growth_gap` is unfiltered.
    """
    entries = tuple(MetricReadFilter.create(name, [_STORE], scope="sales_vs_ly") for name in ("sales", "sales_ly"))
    metrics = (MetricParameter("sales_vs_ly", alias="growth_gap"), MetricParameter("sales_growth", alias="sales_vs_ly"))
    rows = _rows(_sql(base_engine, metrics, ["ticket_id__region"], optimizations, entries))

    assert {row["ticket_id__region"]: (row["growth_gap"], row["sales_vs_ly"]) for row in rows} == {
        "east": (7.0, 12 / 28),
        "west": (-6.0, 4 / 5),
    }


@_OPTIMIZATIONS
@pytest.mark.parametrize(
    "metric_names",
    (("sales_vs_ly", "sales_growth"), ("sales_growth", "sales_vs_ly")),
    ids=("scoped_first", "scoped_last"),
)
def test_a_scoped_requested_metric_stays_apart_from_its_unscoped_read_as_an_input(
    base_engine: MetricFlowEngine, optimizations: frozenset[DataflowPlanOptimization], metric_names: Sequence[str]
) -> None:
    """`sales_vs_ly` scoped to itself, beside `sales_growth`, which reads `sales_vs_ly` as an input outside the scope.

    The requested `sales_vs_ly` carries its scope as its identity, so neither read is taken for the other, in either
    order: `sales_vs_ly` reads store rows (east 40 - 28), and `sales_growth` all rows (east 7 / 53, not 12 / 53).
    """
    entries = tuple(MetricReadFilter.create(name, [_STORE], scope="sales_vs_ly") for name in ("sales", "sales_ly"))
    rows = _rows(_sql(base_engine, _metrics(*metric_names), ["ticket_id__region"], optimizations, entries))

    assert {row["ticket_id__region"]: (row["sales_vs_ly"], row["sales_growth"]) for row in rows} == {
        "east": (12.0, pytest.approx(0.132, abs=5e-4)),
        "west": (4.0, -6 / 55),
    }
    assert {row["ticket_id__region"]: row["sales_growth"] for row in rows}["east"] == 7 / 53


def test_ordering_by_a_bare_name_with_two_aliased_readings_is_refused(base_engine: MetricFlowEngine) -> None:
    """`sales_growth AS a` and `sales_growth AS b`, ordered by `sales_growth`: refused, naming both columns."""
    entries = tuple(
        MetricReadFilter.create(name, [_STORE], scope=scope) for scope in ("a", "b") for name in ("sales", "sales_ly")
    )
    request = MetricFlowQueryRequest.create(
        metrics=(MetricParameter("sales_growth", alias="a"), MetricParameter("sales_growth", alias="b")),
        group_by_names=["ticket_id__region"],
        order_by_names=["sales_growth"],
        dataflow_plan_optimizations=set(_ALL),
        metric_read_filters=entries,
    )
    with pytest.raises(InvalidQueryException) as raised:
        with SequentialIdGenerator.id_number_space(0):
            base_engine.explain(request)
    assert "The order-by item 'sales_growth' matches more than one output column: 'a', 'b'." in str(raised.value)


@pytest.mark.parametrize(
    ("metric_names", "entry", "reason"),
    (
        # An entry the request never reaches.
        (
            ("sales",),
            MetricReadFilter.create("sales", [_STORE], parent="sales_vs_ly"),
            "the entry on metric 'sales' under parent 'sales_vs_ly' reaches no read: the request never reads metric"
            " 'sales' as the entry names it",
        ),
        (
            ("sales_per_unit", "sales_vs_ly"),
            MetricReadFilter.create("units", [_STORE], scope="sales_vs_ly"),
            "the entry on metric 'units' scoped to 'sales_vs_ly' reaches no read",
        ),
        (
            ("sales",),
            MetricReadFilter.create("units", [_STORE], own=True),
            "the own-filter entry on metric 'units' reaches no read",
        ),
        # A read entry under a cumulative or conversion metric's input.
        (
            ("sales_to_date",),
            MetricReadFilter.create("sales", [_STORE]),
            "the entry on metric 'sales' reaches metric 'sales' as an input of the cumulative or conversion metric"
            " 'sales_to_date', where read entries do not apply",
        ),
        (
            ("units_to_sales",),
            MetricReadFilter.create("units", [_STORE]),
            "the entry on metric 'units' reaches metric 'units' as an input of the cumulative or conversion metric"
            " 'units_to_sales', where read entries do not apply",
        ),
        (
            ("sales_vs_ly", "sales_to_date"),
            MetricReadFilter.create("sales", [_STORE]),
            "as an input of the cumulative or conversion metric 'sales_to_date'",
        ),
        # An own entry on a metric read as a conversion input, alone or beside a read that takes it.
        (
            ("units_to_sales",),
            MetricReadFilter.create("sales", [_STORE], own=True),
            "the own-filter entry on metric 'sales' reaches metric 'sales' as the conversion input of"
            " 'units_to_sales', where its filter cannot be resolved",
        ),
        (
            ("units_to_sales", "sales"),
            MetricReadFilter.create("sales", [_STORE], own=True),
            "the own-filter entry on metric 'sales' reaches metric 'sales' as the conversion input of"
            " 'units_to_sales', where its filter cannot be resolved",
        ),
    ),
    ids=(
        "unread_parent",
        "unread_scope",
        "unread_own",
        "cumulative_input",
        "conversion_base_input",
        "cumulative_input_beside_a_planned_read",
        "own_on_conversion_input_only",
        "own_on_conversion_input_beside_a_planned_read",
    ),
)
def test_an_entry_that_reaches_no_read_it_applies_to_is_refused_by_name(
    base_engine: MetricFlowEngine, metric_names: Sequence[str], entry: MetricReadFilter, reason: str
) -> None:
    """Findings 3 to 5 of the review: one walk over the request's reads refuses, naming the entry and its metric.

    Each was accepted before and filtered nothing, or, for an own entry read as a conversion input, raised a
    `RuntimeError` while the plan was built: with the metric read only there, or beside a read that takes the entry.
    """
    with pytest.raises(InvalidQueryException) as raised:
        _sql(base_engine, _metrics(*metric_names), ["metric_time__day"], _ALL, [entry])
    assert reason in str(raised.value)


def test_an_own_entry_on_a_metric_read_as_a_group_by_metric_is_refused(base_engine: MetricFlowEngine) -> None:
    """`units` with an own entry, read as a group-by metric in the query's filter: refused, naming the metric.

    The group-by metric's subquery is planned without the request's entries, so the request rendered with `units`
    unfiltered there, unlike the manifest copy whose `units` carries the filter as its own.
    """
    where = ("{{ Metric('units', group_by=['ticket_id']) }} >= 2",)
    entry = MetricReadFilter.create("units", [_STORE], own=True)
    for metric_names in (("sales",), ("sales", "units")):
        with pytest.raises(InvalidQueryException) as raised:
            _sql(base_engine, _metrics(*metric_names), ["ticket_id__region"], _ALL, [entry], where)
        assert (
            "the own-filter entry on metric 'units' reaches metric 'units' read as, or inside, a group-by metric"
            in str(raised.value)
        )


def test_an_own_entry_on_a_metric_read_inside_a_nested_group_by_metric_is_refused() -> None:
    """`units` with an own entry, read in a group-by metric that another group-by metric's own filter names.

    `sales_vs_ly` carries the YAML filter `{{ Metric('units', group_by=['ticket_id']) }} >= 2`, and the request filters
    on `{{ Metric('sales_vs_ly', group_by=['ticket_id']) }}`. The `sales_vs_ly` subquery is parsed on its own, so the
    `units` subquery its filter plans is not among the request's group-by metrics. The walk finds it in that filter:
    the entry is refused, where it was accepted and left those `units` reads unfiltered, unlike the manifest copy.
    """
    manifest = copy.deepcopy(_manifest())
    sales_vs_ly = next(metric for metric in manifest.metrics if metric.name == "sales_vs_ly")
    sales_vs_ly.filter = PydanticWhereFilterIntersection(
        where_filters=[PydanticWhereFilter(where_sql_template="{{ Metric('units', group_by=['ticket_id']) }} >= 2")]
    )
    where = ("{{ Metric('sales_vs_ly', group_by=['ticket_id']) }} > -100",)
    entry = MetricReadFilter.create("units", [_STORE], own=True)

    with pytest.raises(InvalidQueryException) as raised:
        _sql(_engine(manifest), _metrics("units"), ["ticket_id__region"], _ALL, [entry], where)
    assert "the own-filter entry on metric 'units' reaches metric 'units' read as, or inside, a group-by metric" in str(
        raised.value
    )
