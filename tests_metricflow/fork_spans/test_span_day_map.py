"""FORK: a span model read on another day, through the day map its time dimension declares (`span_day_map.py`).

The claims checked here, with no database (the rows are `test_span_day_map_rows.py`'s):

- A day map is well formed or refused by name, by the validation rule and by the read-on rule alike: exactly one of
  `span_day_shift` and `span_day_from`; a shift that is an integer or one bound parameter; a `span_day_from` that is
  a column's name, never SQL; a `span_day_lag` of two integers `0 <= min <= max`, with `span_day_from` only; on a
  span model's time dimension dated as the model's own aggregation time dimension, which is not it.
- A read-on entry on a span model's time dimension that declares no map is refused, as it was before the map.
- A read on a mapped dimension renders the mapped read (`_mapped_span_periods_sql`) at every grain and over the whole
  range, its scan bounded by the declared lag and its numbering guarded against a column that does not rise; a
  shift renders the unmapped read with the windows moved. Each renders with the passthrough planner alone and with
  every optimization, as the embedding service renders, and no select names a column twice.
- A request with no read-on entry renders as it did before the map: `span_periods_sql` without a map is untouched.
- The whole-range mapped read keeps the shape that lets PostgreSQL read it in parallel and estimate it whole.

Each query runs through `MetricFlowEngine.explain` with a stub SQL client and renders Postgres SQL.
"""

from __future__ import annotations

import pathlib
import textwrap
from typing import Iterator, List, Optional, Sequence

import pytest
from metricflow_semantics.dag.sequential_id import SequentialIdGenerator
from metricflow_semantics.errors.error_classes import InvalidQueryException
from metricflow_semantics.model.semantic_manifest_lookup import SemanticManifestLookup
from metricflow_semantics.query.metric_read_filter import MetricReadFilter, MetricReadOn
from metricflow_semantics.specs.query_param_implementations import MetricParameter
from metricflow_semantics.test_helpers.manifest_helpers import mf_load_manifest_from_yaml_directory
from metricflow_semantics.time.time_spine_source import TimeSpineSource

from metricflow.dataflow.optimizer.dataflow_optimizer_factory import DataflowPlanOptimization
from metricflow.dataset import convert_semantic_model
from metricflow.engine.metricflow_engine import MetricFlowEngine, MetricFlowQueryRequest
from metricflow.protocols.sql_client import SqlEngine
from metricflow.sql.render.postgres import PostgresSQLSqlPlanRenderer
from metricflow.sql.sql_plan import SqlPlan
from metricflow.sql.sql_select_node import SqlSelectStatementNode
from metricflow_semantic_interfaces.implementations.semantic_manifest import PydanticSemanticManifest
from metricflow_semantic_interfaces.parsing.dir_to_model import parse_yaml_files_to_validation_ready_semantic_manifest
from metricflow_semantic_interfaces.parsing.objects import YamlConfigFile
from metricflow_semantic_interfaces.type_enums.time_granularity import TimeGranularity
from metricflow_semantic_interfaces.validations.semantic_manifest_validator import SemanticManifestValidator
from metricflow_semantic_interfaces.validations.semantic_models import SemanticModelValidityWindowRule
from metricflow_semantic_interfaces.validations.span_day_map import SpanDayMapError, span_day_map
from metricflow_semantic_interfaces.validations.validator_helpers import SemanticManifestValidationException

_MANIFEST_DIRECTORY = pathlib.Path(__file__).parent / "day_map_manifest"
_SOURCE_SCHEMA = "day_map"
_SPAN_RANGE_SQL = ("CAST(:range_from AS DATE)", "CAST(:range_to AS DATE)")
_ALL = frozenset(DataflowPlanOptimization.all_optimizations())
_PASSTHROUGH_ONLY = frozenset({DataflowPlanOptimization.PASSTHROUGH_METRIC_EVALUATION})
_DEFAULT = frozenset(DataflowPlanOptimization.enabled_optimizations())
# A read-on entry needs the passthrough planner, so a read on a mapped dimension renders with every optimization, as
# the embedding service renders, and with the passthrough planner alone.
_OPTIMIZATIONS = pytest.mark.parametrize("optimizations", (_ALL, _PASSTHROUGH_ONLY), ids=("all", "passthrough_only"))
_GRAINS = (
    None,
    "metric_time__day",
    "metric_time__week",
    "metric_time__month",
    "metric_time__fiscal_week",
    "metric_time__fiscal_period",
)
_ID_START = 95000


class _StubSqlClient:
    """The two attributes `MetricFlowEngine.explain` reads from its client: it renders, it never executes."""

    sql_engine_type = SqlEngine.POSTGRES
    sql_plan_renderer = PostgresSQLSqlPlanRenderer()


@pytest.fixture(scope="module")
def engine() -> Iterator[MetricFlowEngine]:  # noqa: D103
    saved = convert_semantic_model.SPAN_RANGE_SQL
    convert_semantic_model.SPAN_RANGE_SQL = _SPAN_RANGE_SQL
    try:
        manifest = mf_load_manifest_from_yaml_directory(
            _MANIFEST_DIRECTORY, template_mapping={"source_schema": _SOURCE_SCHEMA}
        )
        with SequentialIdGenerator.id_number_space(_ID_START):
            yield MetricFlowEngine(
                semantic_manifest_lookup=SemanticManifestLookup(manifest),
                sql_client=_StubSqlClient(),  # type: ignore[arg-type]
                consistent_id_enumeration=True,
            )
    finally:
        convert_semantic_model.SPAN_RANGE_SQL = saved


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


def _sql(
    engine: MetricFlowEngine,
    metrics: Sequence[MetricParameter],
    group_by_names: Sequence[str],
    optimizations: frozenset[DataflowPlanOptimization],
    read_ons: Sequence[MetricReadOn] = (),
    read_filters: Sequence[MetricReadFilter] = (),
) -> str:
    request = MetricFlowQueryRequest.create(
        metrics=metrics,
        group_by_names=group_by_names,
        dataflow_plan_optimizations=set(optimizations),
        metric_read_ons=read_ons,
        metric_read_filters=read_filters,
    )
    saved = convert_semantic_model.SPAN_RANGE_SQL
    convert_semantic_model.SPAN_RANGE_SQL = _SPAN_RANGE_SQL
    try:
        with SequentialIdGenerator.id_number_space(0):
            explain_result = engine.explain(request)
    finally:
        convert_semantic_model.SPAN_RANGE_SQL = saved
    sql_plan = explain_result.convert_to_execution_plan_result.convert_to_sql_plan_result.sql_plan
    assert _columns_named_twice(sql_plan) == []
    return explain_result.sql_statement.sql


def _read_on(
    engine: MetricFlowEngine,
    metric: str,
    time_dimension: str,
    group_by_name: Optional[str],
    optimizations: frozenset[DataflowPlanOptimization],
) -> str:
    """`metric` read on `time_dimension`, grouped by `group_by_name` or over the whole range."""
    return _sql(
        engine,
        (MetricParameter(metric),),
        [group_by_name] if group_by_name else [],
        optimizations,
        (MetricReadOn.create(time_dimension, scope=metric),),
    )


@_OPTIMIZATIONS
@pytest.mark.parametrize("group_by_name", _GRAINS, ids=lambda name: name or "whole_range")
@pytest.mark.parametrize("metric", ("unit_days", "ending_units", "average_units"))
def test_a_read_on_a_calendar_column_renders_the_mapped_read(
    engine: MetricFlowEngine,
    optimizations: frozenset[DataflowPlanOptimization],
    group_by_name: Optional[str],
    metric: str,
) -> None:
    """The mapped read, its scan bounded by the lag `[364, 371]`, its numbering guarded against a falling column."""
    sql = _read_on(engine, metric, "ly_week_ds", group_by_name, optimizations)
    assert "span_day_from ly_week_aligned does not rise with the day" in sql
    assert "CAST(:range_to AS DATE) - 364" in sql and "CAST(:range_from AS DATE) - 371" in sql
    assert ("span_source_days" in sql) == (group_by_name is not None)
    assert ("AS unread" in sql) == (group_by_name is None)


@_OPTIMIZATIONS
@pytest.mark.parametrize("group_by_name", _GRAINS, ids=lambda name: name or "whole_range")
def test_a_read_on_a_shift_moves_the_windows(
    engine: MetricFlowEngine, optimizations: frozenset[DataflowPlanOptimization], group_by_name: Optional[str]
) -> None:
    """The unmapped read, each window moved 28 days on, the scan's bounds moved 28 days back."""
    sql = _read_on(engine, "unit_days", "prior_ds", group_by_name, optimizations)
    assert "(span.valid_from + 28)" in sql
    assert "span.valid_from <= CAST(:range_to AS DATE) - 28" in sql
    assert "span_source_days" not in sql and "does not rise" not in sql


@pytest.mark.parametrize("optimizations", (_ALL, _DEFAULT), ids=("all", "enabled"))
def test_a_request_without_a_read_on_reads_the_range_s_own_days(
    engine: MetricFlowEngine, optimizations: frozenset[DataflowPlanOptimization]
) -> None:
    """No read-on entry: the read is the unmapped one, as it was before the map."""
    for group_by_name in _GRAINS:
        sql = _sql(engine, (MetricParameter("unit_days"),), [group_by_name] if group_by_name else [], optimizations)
        assert "span_source_days" not in sql and "AS unread" not in sql and "+ 28" not in sql


@_OPTIMIZATIONS
@pytest.mark.parametrize("group_by_name", ("metric_time__week", None), ids=("by_week", "whole_range"))
def test_two_readings_under_two_scopes_compute_each_input_once_per_scope(
    engine: MetricFlowEngine, optimizations: frozenset[DataflowPlanOptimization], group_by_name: Optional[str]
) -> None:
    """A derived metric over a derived one, beside a metric reading it, both read on last year's days.

    Each reading carries a custom metric's entries on `ending_to_average`'s inputs under its own scope, so the two
    readings of `average_units` differ only by their scope: the shape that named `average_units` twice in one select
    (`node_consolidator.py`). `_sql` asserts none does.
    """
    entries = tuple(
        MetricReadFilter.create(name, ["{{ Entity('location') }} = 'a'"], parent="ending_to_average", scope=scope)
        for scope in ("r", "g")
        for name in ("average_units", "ending_units")
    )
    _sql(
        engine,
        (MetricParameter("ending_to_average", alias="r"), MetricParameter("ending_to_average_gap", alias="g")),
        [group_by_name] if group_by_name else [],
        optimizations,
        (MetricReadOn.create("ly_week_ds", scope="r"), MetricReadOn.create("ly_week_ds", scope="g")),
        entries,
    )


def test_a_read_on_a_span_dimension_with_no_map_is_refused(engine: MetricFlowEngine) -> None:
    """`unmapped_ds` declares no map: the span read binds the range's own days, so the entry is refused."""
    with pytest.raises(InvalidQueryException, match="on the span model 'positions', whose read binds the range's own"):
        _sql(
            engine,
            (MetricParameter("unit_days"),),
            [],
            _ALL,
            (MetricReadOn.create("unmapped_ds", scope="unit_days"),),
        )


def _positions_yaml_with(prior_ds_meta: str) -> List[YamlConfigFile]:
    """The manifest's files, `prior_ds`'s `config.meta` replaced by `prior_ds_meta` (YAML at the meta's indent)."""
    files = []
    for path in sorted(_MANIFEST_DIRECTORY.glob("*.yaml")):
        contents = path.read_text().replace("$source_schema", _SOURCE_SCHEMA)
        if path.name == "positions.yaml":
            original = "        meta:\n          span_day_shift: 28\n"
            assert original in contents
            contents = contents.replace(original, "        meta:\n" + textwrap.indent(prior_ds_meta, " " * 10))
        files.append(YamlConfigFile(filepath=str(path), contents=contents))
    return files


def _validate(files: List[YamlConfigFile]) -> PydanticSemanticManifest:
    manifest = parse_yaml_files_to_validation_ready_semantic_manifest(files).semantic_manifest
    SemanticManifestValidator[PydanticSemanticManifest]([SemanticModelValidityWindowRule()]).checked_validations(
        manifest
    )
    return manifest


def test_the_manifest_s_maps_are_valid() -> None:  # noqa: D103
    manifest = _validate(_positions_yaml_with("span_day_shift: 28\n"))
    positions = next(model for model in manifest.semantic_models if model.name == "positions")
    shift = span_day_map(positions, "prior_ds")
    assert shift is not None and shift.shift_sql == "28" and shift.from_column is None
    bound_manifest = _validate(_positions_yaml_with("span_day_shift: ':abp_prior_period_shift_days'\n"))
    bound_positions = next(model for model in bound_manifest.semantic_models if model.name == "positions")
    bound = span_day_map(bound_positions, "prior_ds")
    assert bound is not None and bound.shift_sql == "CAST(:abp_prior_period_shift_days AS INTEGER)"
    calendar = span_day_map(positions, "ly_cal_ds")
    assert calendar is not None and calendar.from_column == "ly_cal_aligned" and calendar.lag == (365, 366)
    assert span_day_map(positions, "unmapped_ds") is None


@pytest.mark.parametrize(
    ("meta", "message"),
    (
        ("span_day_shift: 28\nspan_day_from: ly_cal_aligned\nspan_day_lag: [1, 2]\n", "declares both of"),
        ("span_day_lag: [1, 2]\n", "declares neither of"),
        ("span_day_shift: '28 days'\n", "shifts by '28 days'"),
        ("span_day_shift: ':abp_shift; DROP TABLE x'\n", "a shift is an integer or one bound parameter"),
        ("span_day_shift: 28\nspan_day_lag: [1, 2]\n", "with a shift, which needs none"),
        ("span_day_from: 'd.ly_cal_aligned - 1'\nspan_day_lag: [365, 366]\n", "is the name of a day spine column"),
        ("span_day_from: ly_cal_aligned\n", "declares `span_day_lag` as None"),
        ("span_day_from: ly_cal_aligned\nspan_day_lag: [366, 365]\n", "0 <= min <= max"),
        # A trailing newline, which a pattern ending in `$` lets through: each value is matched whole.
        ('span_day_shift: ":abp_prior_period_shift_days\\n"\n', "a shift is an integer or one bound parameter"),
        ('span_day_from: "ly_cal_aligned\\n"\nspan_day_lag: [365, 366]\n', "is the name of a day spine column"),
        ("span_day_from: ly_cal_aligned\nspan_day_lag: [365]\n", "two integers"),
    ),
)
def test_a_malformed_map_is_refused_by_name(meta: str, message: str) -> None:
    """By the validation rule and by the parser the engine reads it with, naming the model and the dimension."""
    files = _positions_yaml_with(meta)
    with pytest.raises(SemanticManifestValidationException, match="dimension 'prior_ds' of semantic model 'positions'"):
        _validate(files)
    manifest = parse_yaml_files_to_validation_ready_semantic_manifest(files).semantic_manifest
    positions = next(model for model in manifest.semantic_models if model.name == "positions")
    with pytest.raises(SpanDayMapError) as raised:
        span_day_map(positions, "prior_ds")
    assert message in str(raised.value)


@pytest.mark.parametrize(
    ("replace", "by", "message"),
    (
        # On the model's own aggregation time dimension.
        (
            "    - name: ds\n      type: time\n      type_params:\n        time_granularity: day\n",
            "    - name: ds\n      type: time\n      type_params:\n        time_granularity: day\n"
            "      config:\n        meta:\n          span_day_shift: 7\n",
            "on the model's own aggregation time dimension",
        ),
        # Dated otherwise than the model's own aggregation time dimension.
        (
            "    - name: ly_cal_ds\n      type: time\n      expr: ds\n",
            "    - name: ly_cal_ds\n      type: time\n      expr: valid_from\n",
            "whose expression is not that of the model's own aggregation time dimension 'ds'",
        ),
        # On a categorical dimension.
        (
            "    - name: span_is_last\n      type: categorical\n",
            "    - name: span_is_last\n      type: categorical\n"
            "      config:\n        meta:\n          span_day_shift: 7\n",
            "on a dimension that is not a time dimension",
        ),
    ),
    ids=("own_dimension", "dated_otherwise", "categorical"),
)
def test_a_map_on_the_wrong_dimension_is_refused_by_name(replace: str, by: str, message: str) -> None:  # noqa: D103
    files = []
    for path in sorted(_MANIFEST_DIRECTORY.glob("*.yaml")):
        contents = path.read_text().replace("$source_schema", _SOURCE_SCHEMA)
        if path.name == "positions.yaml":
            assert replace in contents
            contents = contents.replace(replace, by)
        files.append(YamlConfigFile(filepath=str(path), contents=contents))
    with pytest.raises(SemanticManifestValidationException, match=message):
        _validate(files)


def test_a_map_on_a_model_with_no_validity_window_is_refused_by_name() -> None:  # noqa: D103
    files = [
        YamlConfigFile(filepath=str(path), contents=path.read_text().replace("$source_schema", _SOURCE_SCHEMA))
        for path in sorted(_MANIFEST_DIRECTORY.glob("*.yaml"))
    ]
    files.append(
        YamlConfigFile(
            filepath="inline_for_test",
            contents=textwrap.dedent(
                """\
                semantic_model:
                  name: receipts
                  node_relation:
                    schema_name: day_map
                    alias: fct_receipts
                  defaults:
                    agg_time_dimension: ds
                  primary_entity: receipt
                  dimensions:
                    - name: ds
                      type: time
                      type_params:
                        time_granularity: day
                    - name: prior_ds
                      type: time
                      expr: ds
                      type_params:
                        time_granularity: day
                      config:
                        meta:
                          span_day_shift: 28
                  measures:
                    - name: received_units
                      agg: sum
                """
            ),
        )
    )
    with pytest.raises(SemanticManifestValidationException, match="on a model with no validity window"):
        _validate(files)


def test_the_whole_range_mapped_read_keeps_a_parallel_read_and_its_estimate() -> None:
    """The whole-range read on a calendar column, as PostgreSQL reads the unmapped one: in parallel, estimated whole.

    A CTE, a window function and a correlated sub-query each keep PostgreSQL from reading the spans in parallel
    workers, and a GROUP BY in the period, or a `>` on the per-span day count, shrinks the read's estimate so a join
    over it is planned for too few rows. On Inventory Efficiency's table by vendor and style, year to date, either
    cost the read far more than the unmapped read. So the read is one derived table and none of those.
    """
    manifest = mf_load_manifest_from_yaml_directory(
        _MANIFEST_DIRECTORY, template_mapping={"source_schema": _SOURCE_SCHEMA}
    )
    positions = next(model for model in manifest.semantic_models if model.name == "positions")
    day_map = span_day_map(positions, "ly_cal_ds")
    assert day_map is not None
    lookup = SemanticManifestLookup(manifest)
    validity_dims = convert_semantic_model.span_validity_dimensions(positions, lookup.manifest_object_lookup)
    day_spine = TimeSpineSource.build_standard_time_spine_sources(manifest)[TimeGranularity.DAY]
    saved = convert_semantic_model.SPAN_RANGE_SQL
    convert_semantic_model.SPAN_RANGE_SQL = _SPAN_RANGE_SQL
    try:
        sql = convert_semantic_model.span_periods_sql(
            "day_map.fct_positions", validity_dims, day_spine, None, None, day_map
        )
    finally:
        convert_semantic_model.SPAN_RANGE_SQL = saved
    # The read spells its SQL in capitals; its error message is in lowercase.
    assert "WITH " not in sql and " OVER " not in sql and "LAG(" not in sql and "GROUP BY" not in sql
    assert "EXISTS" not in sql and "LATERAL" not in sql
    assert "WIDTH_BUCKET(" in sql and sql.endswith(", 0) <> 0")
