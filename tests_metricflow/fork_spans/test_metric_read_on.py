"""FORK: a request may read a metric, or one input of one parent named by its alias, on another time dimension.

`MetricFlowQueryRequest.metric_read_ons` (`metricflow_semantics/query/metric_read_filter.py`, `MetricReadOn`) carries
entries. Each reads, under one requested metric, that metric itself, or a metric read below it (limited to one parent
and one input alias), and every read below that, on another time dimension of its fact. The claims checked here:

- A metric read on another time dimension returns the rows of a manifest copy of its tree whose simple metrics
  aggregate on that dimension: simple, ratio, derived, and joined to the time spine with a fill. Beside the same
  metric read as it always is, each reading keeps its own rows.
- A change member reading one metric twice, under the aliases `current` and `basis`, reads `basis` alone on another
  time dimension, and a filter entry naming `current` by its alias filters that input alone: the rows of the manifest
  member over the copy. Two readings of it on two dates, and a read two levels down, stay apart.
- A filter on the metric's own day filters the fact under a time-spine join, as on the copy, where the dimension read
  on is the aggregation time dimension (`MetricQueryHelper.split_filters_by_aggregation_time_dimension_references`).
- Ordering and a limit apply to the reading by its alias; the duplicate-metric rule counts (name, alias) pairs.
- An entry naming a metric's own time dimension reads it as it always does.
- Every entry that cannot apply as written is refused by name at parse time, and so is a filter entry's input alias
  that names no input; the depth-first planner refuses a request carrying any.
- The read-on source nodes are built in an id space of their own, one per semantic model and time dimension it
  declares that some input aggregates on another, none for a span model; a builder that planned a request with
  entries plans the same request without them as a fresh builder does.

Each query runs through `MetricFlowEngine.explain` with a stub SQL client, and renders Postgres SQL with every
dataflow optimization on, as the render service runs it, and with the passthrough planner alone. No select in it may
name a column twice. Rows are read by running that SQL on SQLite over small tables, so the module needs no database.
"""

from __future__ import annotations

import copy
import pathlib
import re
import sqlite3
from typing import Dict, Iterator, List, Optional, Sequence, Tuple

import pytest
from metricflow_semantics.dag.sequential_id import READ_ON_SOURCES_ID_START, SequentialIdGenerator
from metricflow_semantics.errors.error_classes import InvalidQueryException
from metricflow_semantics.model.semantic_manifest_lookup import SemanticManifestLookup
from metricflow_semantics.query.metric_read_filter import MetricReadFilter, MetricReadOn
from metricflow_semantics.specs.query_param_implementations import MetricParameter, OrderByParameter
from metricflow_semantics.test_helpers.manifest_helpers import mf_load_manifest_from_yaml_directory

from metricflow.dataflow.dataflow_plan import DataflowPlanNode
from metricflow.dataflow.optimizer.dataflow_optimizer_factory import DataflowPlanOptimization
from metricflow.dataset import convert_semantic_model
from metricflow.engine.metricflow_engine import MetricFlowEngine, MetricFlowQueryRequest
from metricflow.protocols.sql_client import SqlEngine
from metricflow.sql.render.postgres import PostgresSQLSqlPlanRenderer
from metricflow.sql.sql_plan import SqlPlan
from metricflow.sql.sql_select_node import SqlSelectStatementNode
from metricflow_semantic_interfaces.implementations.filters.where_filter import (
    PydanticWhereFilter,
    PydanticWhereFilterIntersection,
)
from metricflow_semantic_interfaces.implementations.semantic_manifest import PydanticSemanticManifest
from metricflow_semantic_interfaces.type_enums import MetricType

_MANIFEST_DIRECTORY = pathlib.Path(__file__).parent / "read_on_manifest"
_LY = "ly_for_date"
_PP = "pp_for_date"
_HAS_LY = "{{ Dimension('line__has_ly') }} = 1"
_ALL = frozenset(DataflowPlanOptimization.all_optimizations())
_PASSTHROUGH_ONLY = frozenset({DataflowPlanOptimization.PASSTHROUGH_METRIC_EVALUATION})
_OPTIMIZATIONS = pytest.mark.parametrize("optimizations", (_ALL, _PASSTHROUGH_ONLY), ids=("all", "passthrough_only"))
_DATES = pytest.mark.parametrize("time_dimension", (_LY, _PP))
_DAY = ["metric_time__day"]
# A span model is read only inside a range; the engine is built under one, and no test reads the span model.
_SPAN_RANGE_SQL = ("CAST('2026-01-01' AS DATE)", "CAST('2026-01-31' AS DATE)")

# (line_id, ds, ly_for_date, net_amount, units, tickets, channel, has_ly). `pp_for_date` is the line's day + 7.
_LINES = (
    (1, "2025-01-01", "2026-01-02", 10, 1, 1, "store", 1),
    (2, "2025-01-02", "2026-01-03", 20, 2, 1, "web", 1),
    (3, "2025-01-03", "2026-01-04", 30, 3, 2, "store", 0),
    (4, "2026-01-02", "2027-01-01", 40, 4, 1, "store", 1),
    (5, "2026-01-03", "2027-01-02", 50, 5, 2, "web", 0),
    # On the day that is line 1's prior-period day, so a prior-period change has a day with both sides.
    (6, "2025-01-08", "2026-01-09", 5, 1, 1, "store", 1),
)


class _StubSqlClient:
    """The two attributes `MetricFlowEngine.explain` reads from its client: it renders, it never executes."""

    sql_engine_type = SqlEngine.POSTGRES
    sql_plan_renderer = PostgresSQLSqlPlanRenderer()


def _manifest() -> PydanticSemanticManifest:
    return mf_load_manifest_from_yaml_directory(_MANIFEST_DIRECTORY, template_mapping={"source_schema": "s"})


def _engine(manifest: PydanticSemanticManifest) -> MetricFlowEngine:
    saved = convert_semantic_model.SPAN_RANGE_SQL
    convert_semantic_model.SPAN_RANGE_SQL = _SPAN_RANGE_SQL
    try:
        with SequentialIdGenerator.id_number_space(0):
            return MetricFlowEngine(
                semantic_manifest_lookup=SemanticManifestLookup(manifest),
                sql_client=_StubSqlClient(),  # type: ignore[arg-type]
                consistent_id_enumeration=True,
            )
    finally:
        convert_semantic_model.SPAN_RANGE_SQL = saved


@pytest.fixture(scope="module")
def base_engine() -> Iterator[MetricFlowEngine]:  # noqa: D103
    yield _engine(_manifest())


def _with_copy(
    manifest: PydanticSemanticManifest, root: str, time_dimension: str, suffix: str
) -> Tuple[PydanticSemanticManifest, str]:
    """A copy of the manifest adding `root`'s tree read on `time_dimension`, each member named with `suffix`.

    A simple member aggregates on `time_dimension`; a derived or ratio member reads its inputs' copies, a derived
    input's alias set to the name it replaces, as the render service's prior-period copies are written.
    """
    manifest_copy = copy.deepcopy(manifest)
    by_name = {metric.name: metric for metric in manifest_copy.metrics}
    copied: Dict[str, str] = {}

    def copy_tree(name: str) -> str:
        if name in copied:
            return copied[name]
        member = copy.deepcopy(by_name[name])
        member.name = f"{name}{suffix}"
        params = member.type_params
        if member.type is MetricType.SIMPLE:
            assert params.metric_aggregation_params is not None
            params.metric_aggregation_params.agg_time_dimension = time_dimension
        else:
            for metric_input in params.metrics or ():
                metric_input.alias = metric_input.alias or metric_input.name
                metric_input.name = copy_tree(metric_input.name)
            for side in (params.numerator, params.denominator):
                if side is not None:
                    side.name = copy_tree(side.name)
        manifest_copy.metrics.append(member)
        copied[name] = member.name
        return member.name

    return manifest_copy, copy_tree(root)


def _sql(
    engine: MetricFlowEngine,
    metrics: Sequence[MetricParameter],
    group_by_names: Sequence[str],
    optimizations: frozenset[DataflowPlanOptimization],
    metric_read_ons: Sequence[MetricReadOn] = (),
    metric_read_filters: Sequence[MetricReadFilter] = (),
    order_by: Optional[Sequence[OrderByParameter]] = None,
    limit: Optional[int] = None,
) -> str:
    request = MetricFlowQueryRequest.create(
        metrics=metrics,
        group_by_names=group_by_names,
        order_by=order_by,
        limit=limit,
        dataflow_plan_optimizations=set(optimizations),
        metric_read_filters=metric_read_filters,
        metric_read_ons=metric_read_ons,
    )
    with SequentialIdGenerator.id_number_space(0):
        explain_result = engine.explain(request)
    sql_plan = explain_result.convert_to_execution_plan_result.convert_to_sql_plan_result.sql_plan
    assert _columns_named_twice(sql_plan) == []
    return explain_result.sql_statement.sql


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


def _date_trunc(grain: str, value: Optional[str]) -> Optional[str]:
    """Postgres's `DATE_TRUNC` on SQLite's text dates, for the grains the tests ask."""
    if value is None:
        return None
    if grain == "day":
        return value[:10]
    assert grain == "month", grain
    return value[:7] + "-01"


def _rows(sql: str) -> List[Dict[str, object]]:
    """The rows `sql` returns over `_LINES` on SQLite, each as a mapping of column name to value, in order."""
    connection = sqlite3.connect(":memory:")
    try:
        connection.create_function("DATE_TRUNC", 2, _date_trunc)
        connection.execute("ATTACH ':memory:' AS s")
        connection.execute(
            "CREATE TABLE s.lines (line_id INT, ds TEXT, ly_for_date TEXT, net_amount REAL, units INT, tickets INT,"
            " channel TEXT, has_ly INT)"
        )
        connection.executemany("INSERT INTO s.lines VALUES (?, ?, ?, ?, ?, ?, ?, ?)", _LINES)
        connection.execute("CREATE TABLE s.mf_time_spine (ds TEXT)")
        connection.execute(
            "INSERT INTO s.mf_time_spine WITH RECURSIVE d(ds) AS (SELECT '2024-12-28' UNION ALL"
            " SELECT date(ds, '+1 day') FROM d WHERE ds < '2027-01-06') SELECT ds FROM d"
        )
        cursor = connection.execute(sql)
        columns = [description[0] for description in cursor.description]
        assert len(columns) == len(set(columns)), columns
        return [dict(zip(columns, row)) for row in cursor.fetchall()]
    finally:
        connection.close()


def _by_day(rows: List[Dict[str, object]]) -> Dict[object, Dict[str, object]]:
    return {row["metric_time__day"]: row for row in rows}


@_OPTIMIZATIONS
@_DATES
@pytest.mark.parametrize("metric", ("sales", "sales_per_unit", "sales_and_units", "sales_filled"))
def test_a_metric_read_on_another_date_returns_its_copys_rows(
    base_engine: MetricFlowEngine,
    optimizations: frozenset[DataflowPlanOptimization],
    time_dimension: str,
    metric: str,
) -> None:
    """`metric` read as `shifted` on the date returns its copy's rows; beside it, `metric` returns its own."""
    entry = MetricReadOn.create(time_dimension, scope="shifted")
    metrics = (MetricParameter(metric), MetricParameter(metric, alias="shifted"))
    rows = _rows(_sql(base_engine, metrics, _DAY, optimizations, [entry]))

    copy_manifest, copy_name = _with_copy(_manifest(), metric, time_dimension, "_copy")
    copy_metrics = (MetricParameter(metric), MetricParameter(copy_name, alias="shifted"))
    copy_rows = _rows(_sql(_engine(copy_manifest), copy_metrics, _DAY, optimizations))
    plain_rows = _rows(_sql(base_engine, (MetricParameter(metric),), _DAY, optimizations))

    assert _by_day(rows) == _by_day(copy_rows)
    assert {day: row[metric] for day, row in _by_day(rows).items() if row[metric] is not None} == {
        day: row[metric] for day, row in _by_day(plain_rows).items() if row[metric] is not None
    }
    assert any(row["shifted"] != row[metric] for row in rows)


@_OPTIMIZATIONS
def test_the_rows_of_a_reading_on_last_years_date(
    base_engine: MetricFlowEngine, optimizations: frozenset[DataflowPlanOptimization]
) -> None:
    """By hand: `sales` on each line's own day, and as `sales_ly` on the day it is last year's figure for."""
    entry = MetricReadOn.create(_LY, scope="sales_ly")
    metrics = (MetricParameter("sales"), MetricParameter("sales", alias="sales_ly"))
    rows = _by_day(_rows(_sql(base_engine, metrics, _DAY, optimizations, [entry])))

    assert {day: (row["sales"], row["sales_ly"]) for day, row in rows.items()} == {
        "2025-01-01": (10.0, None),
        "2025-01-02": (20.0, None),
        "2025-01-03": (30.0, None),
        "2025-01-08": (5.0, None),
        "2026-01-02": (40.0, 10.0),
        "2026-01-03": (50.0, 20.0),
        "2026-01-04": (None, 30.0),
        "2026-01-09": (None, 5.0),
        "2027-01-01": (None, 40.0),
        "2027-01-02": (None, 50.0),
    }


def _change_member_copy(time_dimension: str) -> PydanticSemanticManifest:
    """The manifest with `sales_vs_basis` and `_pct` as members over a copy of `sales` on `time_dimension`.

    `current` reads days with last year, filtered in YAML, and `basis` reads the copy, as the generated change members
    are written.
    """
    manifest_copy, copy_name = _with_copy(_manifest(), "sales", time_dimension, "_copy")
    for metric in manifest_copy.metrics:
        if metric.name in ("sales_vs_basis", "sales_vs_basis_pct"):
            for metric_input in metric.type_params.metrics or ():
                if metric_input.alias == "current":
                    metric_input.filter = PydanticWhereFilterIntersection(
                        where_filters=[PydanticWhereFilter(where_sql_template=_HAS_LY)]
                    )
                else:
                    metric_input.name = copy_name
    return manifest_copy


def _change_entries(member: str, time_dimension: str) -> Tuple[MetricReadOn, MetricReadFilter]:
    """The requested change `member`'s `basis` read on the date, and its `current` filtered to days with last year."""
    return (
        MetricReadOn.create(time_dimension, scope=member, metric="sales", parent=member, input_alias="basis"),
        MetricReadFilter.create("sales", [_HAS_LY], parent=member, scope=member, input_alias="current"),
    )


@_OPTIMIZATIONS
@_DATES
@pytest.mark.parametrize("member", ("sales_vs_basis", "sales_vs_basis_pct"))
def test_a_change_member_reads_its_basis_alone_on_another_date(
    base_engine: MetricFlowEngine, optimizations: frozenset[DataflowPlanOptimization], time_dimension: str, member: str
) -> None:
    """`basis` alone is read on the date, and `current` alone is filtered: the manifest member over the copy's rows."""
    read_on, read_filter = _change_entries(member, time_dimension)
    rows = _rows(_sql(base_engine, (MetricParameter(member),), _DAY, optimizations, [read_on], [read_filter]))
    copy_engine = _engine(_change_member_copy(time_dimension))
    copy_rows = _rows(_sql(copy_engine, (MetricParameter(member),), _DAY, optimizations))

    assert _by_day(rows) == _by_day(copy_rows)
    assert any(row[member] not in (None, 0) for row in rows)


@_OPTIMIZATIONS
def test_the_rows_of_a_change_on_last_years_date(
    base_engine: MetricFlowEngine, optimizations: frozenset[DataflowPlanOptimization]
) -> None:
    """By hand: this year's sales on days with last year, against last year's, on each day both sides have."""
    read_on, read_filter = _change_entries("sales_vs_basis", _LY)
    rows = _rows(_sql(base_engine, (MetricParameter("sales_vs_basis"),), _DAY, optimizations, [read_on], [read_filter]))

    # 2026-01-02: 40 against 10. 2026-01-03 has no last year (`has_ly` 0), so its `current` is empty.
    assert {day: row["sales_vs_basis"] for day, row in _by_day(rows).items()} == {
        "2025-01-01": None,
        "2025-01-02": None,
        "2025-01-08": None,
        "2026-01-02": 30.0,
        "2026-01-03": None,
        "2026-01-04": None,
        "2026-01-09": None,
        "2027-01-01": None,
        "2027-01-02": None,
    }


@_OPTIMIZATIONS
def test_one_change_member_read_on_two_dates_and_as_it_is_stays_three(
    base_engine: MetricFlowEngine, optimizations: frozenset[DataflowPlanOptimization]
) -> None:
    """`sales_vs_basis` as `vs_ly` and `vs_pp`, each's basis on its date, beside `sales_vs_basis` read as it is."""
    entries = (
        MetricReadOn.create(_LY, scope="vs_ly", metric="sales", parent="sales_vs_basis", input_alias="basis"),
        MetricReadOn.create(_PP, scope="vs_pp", metric="sales", parent="sales_vs_basis", input_alias="basis"),
    )
    metrics = (
        MetricParameter("sales_vs_basis"),
        MetricParameter("sales_vs_basis", alias="vs_ly"),
        MetricParameter("sales_vs_basis", alias="vs_pp"),
    )
    rows = _by_day(_rows(_sql(base_engine, metrics, _DAY, optimizations, entries)))

    for alias, time_dimension in (("vs_ly", _LY), ("vs_pp", _PP)):
        copy_manifest, copy_name = _with_copy(_manifest(), "sales", time_dimension, "_copy")
        for metric in copy_manifest.metrics:
            if metric.name == "sales_vs_basis":
                for metric_input in metric.type_params.metrics or ():
                    if metric_input.alias == "basis":
                        metric_input.name = copy_name
        copy_rows = _by_day(
            _rows(_sql(_engine(copy_manifest), (MetricParameter("sales_vs_basis", alias=alias),), _DAY, optimizations))
        )
        assert {day: row[alias] for day, row in rows.items() if row[alias] is not None} == {
            day: row[alias] for day, row in copy_rows.items() if row[alias] is not None
        }
    # Read as it is, both sides are the same reading.
    assert {row["sales_vs_basis"] for row in rows.values()} <= {0.0, None}
    assert any(row["vs_ly"] not in (None, 0) for row in rows.values())


@_OPTIMIZATIONS
def test_a_read_two_levels_down_stays_apart_from_the_same_member_read_as_it_is(
    base_engine: MetricFlowEngine, optimizations: frozenset[DataflowPlanOptimization]
) -> None:
    """Under `sales_growth`, `sales_vs_basis`'s `basis` is read on last year's date; `sales_vs_basis` beside it is not.

    Without the scope on the member read under `sales_growth`, the two reads of `sales_vs_basis` are taken for one.
    """
    entry = MetricReadOn.create(_LY, scope="sales_growth", metric="sales", parent="sales_vs_basis", input_alias="basis")
    metrics = (MetricParameter("sales_growth"), MetricParameter("sales_vs_basis"))
    rows = _by_day(_rows(_sql(base_engine, metrics, _DAY, optimizations, [entry])))

    assert {row["sales_vs_basis"] for row in rows.values()} <= {0.0, None}
    assert {day: row["sales_growth"] for day, row in rows.items() if row["sales_growth"] is not None} == {
        "2026-01-02": 30.0,
        "2026-01-03": 30.0,
    }


@_OPTIMIZATIONS
def test_a_filter_on_the_own_day_filters_the_fact_under_a_time_spine_join(
    base_engine: MetricFlowEngine, optimizations: frozenset[DataflowPlanOptimization]
) -> None:
    """`sales_filled` read on last year's date, filtered on the line's own day, returns its copy's rows.

    On the copy, the line's own day is not the aggregation time dimension, so the filter filters the fact. Read on
    last year's date, it must too: taken for the aggregation time dimension, it would filter the time spine instead.
    """
    own_day = "{{ TimeDimension('line__ds', 'day') }} >= '2026-01-01'"
    read_on = MetricReadOn.create(_LY, scope="shifted")
    read_filter = MetricReadFilter.create("sales_filled", [own_day], scope="shifted")
    metrics = (MetricParameter("sales_filled", alias="shifted"),)
    rows = _rows(_sql(base_engine, metrics, _DAY, optimizations, [read_on], [read_filter]))

    copy_manifest, copy_name = _with_copy(_manifest(), "sales_filled", _LY, "_copy")
    for metric in copy_manifest.metrics:
        if metric.name == copy_name:
            metric.filter = PydanticWhereFilterIntersection(
                where_filters=[PydanticWhereFilter(where_sql_template=own_day)]
            )
    copy_rows = _rows(_sql(_engine(copy_manifest), (MetricParameter(copy_name, alias="shifted"),), _DAY, optimizations))

    assert _by_day(rows) == _by_day(copy_rows)
    # Only the lines of 2026 pass, on the days they are last year's figures for; every other spine day is filled.
    assert {day: row["shifted"] for day, row in _by_day(rows).items() if row["shifted"] != 0} == {
        "2027-01-01": 40.0,
        "2027-01-02": 50.0,
    }


@_OPTIMIZATIONS
def test_ordering_and_a_limit_by_a_reading_on_another_date(
    base_engine: MetricFlowEngine, optimizations: frozenset[DataflowPlanOptimization]
) -> None:
    """Ordered by `sales_ly` descending, limit 1: the day of last year's largest figure, not this year's."""
    entry = MetricReadOn.create(_LY, scope="sales_ly")
    metrics = (MetricParameter("sales"), MetricParameter("sales", alias="sales_ly"))
    order_by = (OrderByParameter(MetricParameter("sales", alias="sales_ly"), descending=True),)
    rows = _rows(_sql(base_engine, metrics, _DAY, optimizations, [entry], order_by=order_by, limit=1))

    assert [(row["metric_time__day"], row["sales_ly"]) for row in rows] == [("2027-01-02", 50.0)]


def test_the_duplicate_rule_with_read_on_entries_counts_name_alias_pairs(base_engine: MetricFlowEngine) -> None:
    """With a read-on entry alone, `sales` beside `sales AS sales_ly` is accepted, and `sales` twice is refused."""
    entry = MetricReadOn.create(_LY, scope="sales_ly")
    _sql(base_engine, (MetricParameter("sales"), MetricParameter("sales", alias="sales_ly")), _DAY, _ALL, [entry])
    with pytest.raises(InvalidQueryException, match="duplicate metrics"):
        _sql(
            base_engine,
            (MetricParameter("sales"), MetricParameter("sales"), MetricParameter("sales", alias="sales_ly")),
            _DAY,
            _ALL,
            [entry],
        )


@_OPTIMIZATIONS
def test_an_entry_on_a_metrics_own_time_dimension_reads_it_as_it_is(
    base_engine: MetricFlowEngine, optimizations: frozenset[DataflowPlanOptimization]
) -> None:
    """`tickets_ly` aggregates on `ly_for_date` already: read on it, it is the read it always is."""
    entry = MetricReadOn.create(_LY, scope="tickets_ly")
    sql = _sql(base_engine, (MetricParameter("tickets_ly"),), _DAY, optimizations, [entry])

    assert sql == _sql(base_engine, (MetricParameter("tickets_ly"),), _DAY, optimizations)
    assert "Read On" not in sql


def _refusal_cases() -> List[Tuple[str, Sequence[MetricParameter], MetricReadOn, str]]:
    sales = (MetricParameter("sales"),)
    change = (MetricParameter("sales_vs_basis"),)
    return [
        ("no_time_dimension", sales, MetricReadOn.create("", scope="sales"), "names no time dimension"),
        ("unknown_scope", sales, MetricReadOn.create(_LY, scope="other"), "is not a requested metric's output name"),
        (
            "parent_without_metric",
            change,
            MetricReadOn.create(_LY, scope="sales_vs_basis", parent="sales_vs_basis"),
            "names no metric, so it reads the requested metric 'sales_vs_basis' itself",
        ),
        (
            "unknown_metric",
            sales,
            MetricReadOn.create(_LY, scope="sales", metric="nothing"),
            "metric 'nothing' of the read-on entry",
        ),
        (
            "unknown_parent",
            change,
            MetricReadOn.create(_LY, scope="sales_vs_basis", metric="sales", parent="nothing"),
            "the parent 'nothing'",
        ),
        (
            "parent_not_reading_metric",
            change,
            MetricReadOn.create(_LY, scope="sales_vs_basis", metric="units", parent="sales_vs_basis"),
            "metric 'sales_vs_basis' does not read metric 'units' as a direct input",
        ),
        (
            "unknown_input_alias",
            change,
            MetricReadOn.create(_LY, scope="sales_vs_basis", metric="sales", parent="sales_vs_basis", input_alias="x"),
            "does not read metric 'sales' under the input alias 'x'",
        ),
        (
            "input_alias_without_parent",
            change,
            MetricReadOn.create(_LY, scope="sales_vs_basis", metric="sales", input_alias="basis"),
            "names the input alias 'basis' without a parent",
        ),
        (
            "reaches_no_read",
            (MetricParameter("sales_per_unit"),),
            MetricReadOn.create(_LY, scope="sales_per_unit", metric="sales_and_units"),
            "reaches no read",
        ),
        (
            "cumulative_input",
            (MetricParameter("sales_to_date"),),
            MetricReadOn.create(_LY, scope="sales_to_date", metric="sales"),
            "as an input of the cumulative or conversion metric 'sales_to_date'",
        ),
        (
            "cumulative",
            (MetricParameter("sales_to_date"),),
            MetricReadOn.create(_LY, scope="sales_to_date"),
            "reaches the cumulative metric 'sales_to_date'",
        ),
        (
            "conversion",
            (MetricParameter("units_to_sales"),),
            MetricReadOn.create(_LY, scope="units_to_sales"),
            "reaches the conversion metric 'units_to_sales'",
        ),
        (
            "offset_below",
            (MetricParameter("sales_week_ago"),),
            MetricReadOn.create(_LY, scope="sales_week_ago"),
            "reaches metric 'sales', which 'sales_week_ago' reads at an offset",
        ),
        (
            "offset_input",
            (MetricParameter("sales_week_ago"),),
            MetricReadOn.create(_LY, scope="sales_week_ago", metric="sales", parent="sales_week_ago"),
            "reaches metric 'sales', which 'sales_week_ago' reads at an offset",
        ),
        (
            "span_model",
            (MetricParameter("stock"),),
            MetricReadOn.create(_LY, scope="stock"),
            "reaches the simple metric 'stock' on the span model 'stock_spans'",
        ),
        (
            "fact_without_the_dimension",
            (MetricParameter("visits"),),
            MetricReadOn.create(_LY, scope="visits"),
            "whose semantic model 'visits' declares no time dimension 'ly_for_date'",
        ),
        (
            "not_a_time_dimension",
            sales,
            MetricReadOn.create("channel", scope="sales"),
            "declares no time dimension 'channel'",
        ),
        (
            "another_grain",
            sales,
            MetricReadOn.create("ds_month", scope="sales"),
            "is at the grain 'day', and 'ds_month' of 'lines' is at 'month'",
        ),
    ]


@pytest.mark.parametrize(
    ("metrics", "entry", "message"),
    [case[1:] for case in _refusal_cases()],
    ids=[case[0] for case in _refusal_cases()],
)
def test_a_read_on_entry_that_cannot_apply_is_refused_by_name(
    base_engine: MetricFlowEngine, metrics: Sequence[MetricParameter], entry: MetricReadOn, message: str
) -> None:
    """Each is refused at parse time, naming the entry and the metric, never read as it always is."""
    with pytest.raises(InvalidQueryException, match=f"Invalid read-on entry on time dimension.*{_escaped(message)}"):
        _sql(base_engine, metrics, _DAY, _ALL, [entry])


def test_two_read_on_entries_reaching_one_read_are_refused_by_name(base_engine: MetricFlowEngine) -> None:
    """The requested metric read on one date, and its input on another: one read is read on one time dimension."""
    entries = (
        MetricReadOn.create(_LY, scope="sales_vs_basis"),
        MetricReadOn.create(_PP, scope="sales_vs_basis", metric="sales", parent="sales_vs_basis", input_alias="basis"),
    )
    with pytest.raises(InvalidQueryException, match="reaches a read that the read-on entry on 'pp_for_date'"):
        _sql(base_engine, (MetricParameter("sales_vs_basis"),), _DAY, _ALL, entries)


@pytest.mark.parametrize(
    ("entry", "message"),
    (
        (
            MetricReadFilter.create("sales", [_HAS_LY], scope="sales_vs_basis", input_alias="current"),
            "names the input alias 'current' without a parent",
        ),
        (
            MetricReadFilter.create("sales", [_HAS_LY], parent="sales_vs_basis", input_alias="x"),
            "does not read metric 'sales' under the input alias 'x'",
        ),
        (MetricReadFilter.create("sales", [_HAS_LY], own=True, input_alias="current"), "cannot carry an input alias"),
    ),
    ids=("without_parent", "unknown_alias", "own"),
)
def test_a_filter_entrys_input_alias_that_names_no_input_is_refused_by_name(
    base_engine: MetricFlowEngine, entry: MetricReadFilter, message: str
) -> None:
    """A filter entry's input alias names one input of its parent, or the entry is refused."""
    with pytest.raises(InvalidQueryException, match=_escaped(message)):
        _sql(base_engine, (MetricParameter("sales_vs_basis"),), _DAY, _ALL, (), [entry])


@_OPTIMIZATIONS
def test_a_filter_entry_naming_an_input_alias_filters_that_input_alone(
    base_engine: MetricFlowEngine, optimizations: frozenset[DataflowPlanOptimization]
) -> None:
    """`current` filtered to days with last year, `basis` not: their difference is the days without last year."""
    entry = MetricReadFilter.create("sales", [_HAS_LY], parent="sales_vs_basis", input_alias="current")
    rows = _by_day(_rows(_sql(base_engine, (MetricParameter("sales_vs_basis"),), _DAY, optimizations, (), [entry])))

    # Lines 3 and 5 have no last year: their `current` is empty, so the change is empty; every other day's is 0.
    assert {day: row["sales_vs_basis"] for day, row in rows.items()} == {
        "2025-01-01": 0.0,
        "2025-01-02": 0.0,
        "2025-01-03": None,
        "2025-01-08": 0.0,
        "2026-01-02": 0.0,
        "2026-01-03": None,
    }


def test_the_depth_first_planner_refuses_a_request_with_read_on_entries(base_engine: MetricFlowEngine) -> None:
    """Without the passthrough planner, a request carrying read-on entries is refused, never read on its own dates."""
    entry = MetricReadOn.create(_LY, scope="sales_ly")
    metrics = (MetricParameter("sales"), MetricParameter("sales", alias="sales_ly"))
    with pytest.raises(InvalidQueryException, match="read-on entries need the passthrough"):
        _sql(base_engine, metrics, _DAY, frozenset(), [entry])


def test_the_read_on_source_nodes() -> None:
    """One per model and time dimension it declares that some input aggregates on another; none for a span model.

    They are built in an id space of their own, after every other node, so every other node keeps its id, and their
    data sets are resolved at engine start, before any request.
    """
    fresh_builder = _engine(_manifest())._dataflow_plan_builder
    source_node_set = fresh_builder._source_node_set
    resolved = fresh_builder._node_data_set_resolver._node_to_output_data_set
    read_on_nodes = [node for nodes in source_node_set.read_on_source_nodes.values() for node in nodes]
    assert len(read_on_nodes) > 0 and all(node in resolved for node in read_on_nodes)

    described = {
        name: sorted(node.parent_node.description for node in nodes)
        for name, nodes in source_node_set.read_on_source_nodes.items()
    }
    # `lines`: `tickets_ly` aggregates on `ly_for_date`, the rest on `ds`, so every time dimension of it has one.
    # `visits` aggregates on its only one; `stock_spans` is a span model.
    assert described == {
        name: ["Read From SemanticModelDataSet('lines')"] for name in ("ds", "ds_month", "ly_for_date", "pp_for_date")
    }
    for nodes in source_node_set.read_on_source_nodes.values():
        for node in nodes:
            assert node.read_on_date
            assert _id_number(node) >= READ_ON_SOURCES_ID_START
    assert all(_id_number(node) < READ_ON_SOURCES_ID_START for node in source_node_set.all_nodes)


def _id_number(node: DataflowPlanNode) -> int:
    return int(node.node_id.id_str.rpartition("_")[2])


@_OPTIMIZATIONS
def test_read_on_entries_leave_nothing_behind_for_the_next_request(
    optimizations: frozenset[DataflowPlanOptimization],
) -> None:
    """An engine that rendered requests with read-on entries renders requests without them as a fresh engine does."""
    used_engine = _engine(_manifest())
    entry = MetricReadOn.create(_LY, scope="shifted")
    for metric in ("sales", "sales_per_unit", "sales_filled"):
        readings = (MetricParameter(metric), MetricParameter(metric, alias="shifted"))
        _sql(used_engine, readings, _DAY, optimizations, [entry])
    fresh_engine = _engine(_manifest())
    for metric in ("sales", "sales_per_unit", "sales_filled", "sales_vs_basis"):
        plain = (MetricParameter(metric),)
        assert _sql(used_engine, plain, _DAY, optimizations) == _sql(fresh_engine, plain, _DAY, optimizations)


def _escaped(text: str) -> str:
    return re.escape(text)


@_OPTIMIZATIONS
def test_a_reading_renders_the_same_whichever_reading_an_engine_rendered_first(
    optimizations: frozenset[DataflowPlanOptimization],
) -> None:
    """Two fresh engines render readings on two dates in opposite orders: each reading's SQL is the same on both.

    The SQL of a reading depends on its request alone, never on which reading an engine rendered first.
    """
    readings = {
        time_dimension: (
            (MetricParameter("sales"), MetricParameter("sales", alias="shifted")),
            [MetricReadOn.create(time_dimension, scope="shifted")],
        )
        for time_dimension in (_LY, _PP)
    }
    first_engine = _engine(_manifest())
    second_engine = _engine(_manifest())
    first = {
        name: _sql(first_engine, metrics, _DAY, optimizations, entries) for name, (metrics, entries) in readings.items()
    }
    second = {
        name: _sql(second_engine, metrics, _DAY, optimizations, entries)
        for name, (metrics, entries) in reversed(list(readings.items()))
    }
    assert first == second


@_OPTIMIZATIONS
def test_a_reading_on_a_date_beside_a_metric_aggregating_on_it_keeps_its_own_rows(
    base_engine: MetricFlowEngine, optimizations: frozenset[DataflowPlanOptimization]
) -> None:
    """`tickets_ly` aggregates on `ly_for_date`; `sales` read on it comes from its read-on node, never combined with it.

    Both branches aggregate on one time dimension of one model, so a source node taken for the other's would read the
    wrong inputs.
    """
    entry = MetricReadOn.create(_LY, scope="sales_ly")
    metrics = (MetricParameter("tickets_ly"), MetricParameter("sales", alias="sales_ly"))
    rows = _by_day(_rows(_sql(base_engine, metrics, _DAY, optimizations, [entry])))

    assert {day: (row["tickets_ly"], row["sales_ly"]) for day, row in rows.items()} == {
        "2026-01-02": (1, 10.0),
        "2026-01-03": (1, 20.0),
        "2026-01-04": (2, 30.0),
        "2026-01-09": (1, 5.0),
        "2027-01-01": (1, 40.0),
        "2027-01-02": (2, 50.0),
    }


def _copy_rows_match(
    base_engine: MetricFlowEngine,
    metric: str,
    time_dimension: str,
    group_by_names: Sequence[str],
    optimizations: frozenset[DataflowPlanOptimization],
) -> Tuple[List[Dict[str, object]], List[Dict[str, object]]]:
    """The rows of `metric` read as `shifted` on the date, and of its copy aggregating on it, both sorted."""
    entry = MetricReadOn.create(time_dimension, scope="shifted")
    rows = _rows(_sql(base_engine, (MetricParameter(metric, alias="shifted"),), group_by_names, optimizations, [entry]))
    copy_manifest, copy_name = _with_copy(_manifest(), metric, time_dimension, "_copy")
    copy_rows = _rows(
        _sql(_engine(copy_manifest), (MetricParameter(copy_name, alias="shifted"),), group_by_names, optimizations)
    )
    return sorted(rows, key=repr), sorted(copy_rows, key=repr)


@_OPTIMIZATIONS
@_DATES
@pytest.mark.parametrize("group_by_names", ([], ["line__channel"], _DAY), ids=("none", "channel", "day"))
def test_a_semi_additive_metric_read_on_another_date_returns_its_copys_rows(
    base_engine: MetricFlowEngine,
    optimizations: frozenset[DataflowPlanOptimization],
    time_dimension: str,
    group_by_names: Sequence[str],
) -> None:
    """`last_units` takes the latest `ds` in each group; read on the date, as on its copy, `ds` is not its time."""
    rows, copy_rows = _copy_rows_match(base_engine, "last_units", time_dimension, group_by_names, optimizations)
    assert rows == copy_rows


@_OPTIMIZATIONS
@_DATES
@pytest.mark.parametrize("own_day", (False, True), ids=("by_the_date", "by_the_own_day"))
def test_a_spine_joined_metric_read_on_another_date_by_a_named_day_returns_its_copys_rows(
    base_engine: MetricFlowEngine,
    optimizations: frozenset[DataflowPlanOptimization],
    time_dimension: str,
    own_day: bool,
) -> None:
    """`sales_filled` grouped by the date by its own name, or by the line's own day: its copy's rows.

    Read on the date, the date is its aggregation time dimension and the line's own day is not, so the time spine joins
    on the first and never on the second.
    """
    group_by_names = ["line__ds__day"] if own_day else [f"line__{time_dimension}__day"]
    rows, copy_rows = _copy_rows_match(base_engine, "sales_filled", time_dimension, group_by_names, optimizations)
    assert rows == copy_rows


@_OPTIMIZATIONS
@pytest.mark.parametrize("metric", ("sales_and_units", "sales_growth"))
def test_one_derived_metric_read_whole_on_two_dates_stays_two(
    base_engine: MetricFlowEngine, optimizations: frozenset[DataflowPlanOptimization], metric: str
) -> None:
    """`metric` as `on_ly` and as `on_pp`, each tree read on its date: each returns its own copy's rows."""
    entries = (MetricReadOn.create(_LY, scope="on_ly"), MetricReadOn.create(_PP, scope="on_pp"))
    metrics = (MetricParameter(metric, alias="on_ly"), MetricParameter(metric, alias="on_pp"))
    rows = _by_day(_rows(_sql(base_engine, metrics, _DAY, optimizations, entries)))

    for alias, time_dimension in (("on_ly", _LY), ("on_pp", _PP)):
        copy_manifest, copy_name = _with_copy(_manifest(), metric, time_dimension, "_copy")
        copy_rows = _by_day(
            _rows(_sql(_engine(copy_manifest), (MetricParameter(copy_name, alias=alias),), _DAY, optimizations))
        )
        assert {day: row[alias] for day, row in rows.items() if row[alias] is not None} == {
            day: row[alias] for day, row in copy_rows.items() if row[alias] is not None
        }


def test_a_saved_query_refuses_read_on_entries(base_engine: MetricFlowEngine) -> None:
    """A saved query lists no metric in the request for an entry to name, so a request with both is refused."""
    request = MetricFlowQueryRequest.create(
        saved_query_name="daily_sales",
        dataflow_plan_optimizations=set(_ALL),
        metric_read_ons=[MetricReadOn.create(_LY, scope="sales")],
    )
    with SequentialIdGenerator.id_number_space(0):
        with pytest.raises(InvalidQueryException, match="read-on entries can't be specified with a saved query"):
            base_engine.explain(request)


@_OPTIMIZATIONS
def test_an_entry_on_a_span_metrics_own_time_dimension_reads_it_as_it_is(
    base_engine: MetricFlowEngine, optimizations: frozenset[DataflowPlanOptimization]
) -> None:
    """`sales_per_stock` over `sales` and the span metric `stock`, read on `ds`, their own: no refusal, the same SQL.

    Read on its own aggregation time dimension, a span metric is read as it always is, so the span refusal never
    applies to it.
    """
    entry = MetricReadOn.create("ds", scope="sales_per_stock")
    metrics = (MetricParameter("sales_per_stock"),)
    saved = convert_semantic_model.SPAN_RANGE_SQL
    convert_semantic_model.SPAN_RANGE_SQL = _SPAN_RANGE_SQL
    try:
        sql = _sql(base_engine, metrics, _DAY, optimizations, [entry])
        assert sql == _sql(base_engine, metrics, _DAY, optimizations)
    finally:
        convert_semantic_model.SPAN_RANGE_SQL = saved
    assert "Read On" not in sql
