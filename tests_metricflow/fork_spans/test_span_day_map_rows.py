"""FORK: a span model read on another day returns, at every grain, the rows a day-by-day reading of its spans gives.

`span_day_map.py` lets a span model's time dimension declare the day each day of the range reads, and a read-on entry
on it reads the spans there, counting only the days that map (`convert_semantic_model._mapped_span_periods_sql`,
`span_periods_sql` with a shift). Checked here on PostgreSQL, against a reference computed in Python one day at a time
from the same spans:

- every grain boards use: the whole range, day, week, month, fiscal week and fiscal period, by location;
- a sum over the days (`unit_days`), the balance on each period's last and first mapped day (`ending_units`,
  `beginning_units`) and the period's mapped day count (`mapped_days`);
- a fixed shift (`prior_ds`), a week-aligned column with a week 53 (`ly_week_ds`: 2026-12-27 to 2027-01-02 read no
  day, so ranges start, end and run across days that map to none) and a calendar-aligned column across 29 February
  (`ly_cal_ds`: 2024-02-29 maps to no day, and no day reads 2024-02-29, so a span held only there counts in no
  period);
- a reading on last year's days beside this year's, and a custom metric's shape over a derived metric read under two
  scopes (`node_consolidator.py`), each equal to its reading alone;
- a column that does not rise with the day (`ly_bad_ds`) is refused by the read, naming it.

Each query runs with every dataflow optimization on, as the embedding service runs it, and with the passthrough
planner alone. PostgreSQL only, as the span read is written for it; a `--noconftest` run skips them.
"""

from __future__ import annotations

import datetime
from typing import Callable, Dict, Iterator, List, Optional, Sequence, Tuple

import pytest
from metricflow_semantics.model.semantic_manifest_lookup import SemanticManifestLookup
from metricflow_semantics.query.metric_read_filter import MetricReadFilter, MetricReadOn
from metricflow_semantics.specs.dunder_column_association_resolver import DunderColumnAssociationResolver
from metricflow_semantics.specs.query_param_implementations import MetricParameter
from metricflow_semantics.test_helpers.manifest_helpers import mf_load_manifest_from_yaml_directory
from metricflow_semantics.test_helpers.time_helpers import ConfigurableTimeSource

from metricflow.dataflow.optimizer.dataflow_optimizer_factory import DataflowPlanOptimization
from metricflow.dataset import convert_semantic_model
from metricflow.engine.metricflow_engine import MetricFlowEngine, MetricFlowQueryRequest
from metricflow.protocols.sql_client import SqlClient, SqlEngine
from metricflow_semantic_interfaces.test_utils import as_datetime
from tests_metricflow.fork_spans.test_executed_rows import (  # noqa: F401 (fixtures)
    _create_table,
    executing_sql_client,
    schema_name,
)
from tests_metricflow.fork_spans.test_span_day_map import _MANIFEST_DIRECTORY

_Date = datetime.date
_DAY = datetime.timedelta(days=1)
_SPINE_FIRST, _SPINE_LAST = _Date(2023, 1, 1), _Date(2027, 12, 31)
_WEEK_53 = (_Date(2026, 12, 27), _Date(2027, 1, 2))
_LEAP_DAY = _Date(2024, 2, 29)
_NOT_RISING_ON = _Date(2026, 3, 10)
_OPTIMIZATIONS = pytest.mark.parametrize(
    "optimizations",
    (
        frozenset(DataflowPlanOptimization.all_optimizations()),
        frozenset({DataflowPlanOptimization.PASSTHROUGH_METRIC_EVALUATION}),
    ),
    ids=("all", "passthrough_only"),
)
_GRAINS = (
    None,
    "metric_time__day",
    "metric_time__week",
    "metric_time__month",
    "metric_time__fiscal_week",
    "metric_time__fiscal_period",
)
_METRICS = ("unit_days", "ending_units", "beginning_units", "mapped_days")


def _days(first: _Date, last: _Date) -> Iterator[_Date]:
    day = first
    while day <= last:
        yield day
        day += _DAY


def _ly_week(day: _Date) -> Optional[_Date]:
    """Week-aligned last year, as a 53-week calendar has it: week 53 reads no day, and the weeks after read 371 back."""
    if day < _WEEK_53[0]:
        return day - 364 * _DAY
    if day <= _WEEK_53[1]:
        return None
    return day - 371 * _DAY


def _ly_cal(day: _Date) -> Optional[_Date]:
    """The same month and day a year before; 29 February reads none, so no day reads it either."""
    if day.month == 2 and day.day == 29:
        return None
    return day.replace(year=day.year - 1)


def _ly_bad(day: _Date) -> Optional[_Date]:
    """`_ly_week` with one day that reads back before the day before it: a column that does not rise."""
    return _Date(2025, 3, 1) if day == _NOT_RISING_ON else _ly_week(day)


_MAPS: Dict[str, Callable[[_Date], Optional[_Date]]] = {
    "prior_ds": lambda day: day - 28 * _DAY,
    "ly_week_ds": _ly_week,
    "ly_cal_ds": _ly_cal,
}


def _fiscal_week(day: _Date) -> str:
    return f"W{(day - _SPINE_FIRST).days // 7:04d}"


def _fiscal_period(day: _Date) -> str:
    return f"P{(day - _SPINE_FIRST).days // 28:03d}"


def _spans() -> List[Tuple[str, _Date, Optional[_Date], int]]:
    """Each location's spans, (location, valid_from, valid_to or None for open, units).

    `a` changes every few days without a hole, with spans that start and end on 29 February and around week 53, and
    ends open; `b` has holes, one of them on 29 February alone.
    """
    boundaries = set()
    day, step = _Date(2023, 1, 1), 0
    while day < _Date(2027, 6, 1):
        boundaries.add(day)
        day += (9, 1, 16, 5, 30, 2, 12)[step % 7] * _DAY
        step += 1
    boundaries |= {_Date(2024, 2, 28), _LEAP_DAY, _Date(2024, 3, 1), _Date(2025, 12, 27), _Date(2025, 12, 28)}
    boundaries.add(_Date(2027, 6, 1))
    ordered = sorted(boundaries)
    spans: List[Tuple[str, _Date, Optional[_Date], int]] = [
        ("a", start, end, (3, 7, 2, 11, 5, 8, 1)[index % 7])
        for index, (start, end) in enumerate(zip(ordered, ordered[1:]))
    ]
    spans.append(("a", ordered[-1], None, 6))
    spans += [
        ("b", _Date(2024, 1, 10), _LEAP_DAY, 4),
        ("b", _LEAP_DAY, _Date(2024, 3, 1), 40),
        ("b", _Date(2024, 3, 5), _Date(2024, 5, 1), 6),
        ("b", _Date(2025, 1, 1), _Date(2025, 3, 20), 9),
        ("b", _Date(2025, 12, 20), _Date(2026, 1, 10), 3),
        ("b", _Date(2026, 1, 15), None, 5),
    ]
    return spans


def _units_on(spans: Sequence[Tuple[str, _Date, Optional[_Date], int]], location: str, day: _Date) -> Optional[int]:
    """The units the location's spans hold on `day`, or None when no span covers it."""
    held = [
        units for loc, start, end, units in spans if loc == location and start <= day and (end is None or day < end)
    ]
    return sum(held) if held else None


def _period_key(grain: Optional[str], day: _Date) -> str:
    """The group a mapped day falls in, as the query returns it."""
    if grain is None:
        return ""
    if grain == "metric_time__day":
        return day.isoformat()
    if grain == "metric_time__week":
        return (day - day.weekday() * _DAY).isoformat()
    if grain == "metric_time__month":
        return day.replace(day=1).isoformat()
    if grain == "metric_time__fiscal_week":
        return _fiscal_week(day)
    return _fiscal_period(day)


# (location, period) mapped to a metric's value.
_Rows = Dict[Tuple[str, str], float]


def _expected(map_name: str, first: _Date, last: _Date, grain: Optional[str], metric: str) -> _Rows:
    """The metric by location and period, read one mapped day at a time."""
    spans = _spans()
    periods: Dict[str, List[_Date]] = {}
    for day in _days(first, last):
        if _MAPS[map_name](day) is not None:
            periods.setdefault(_period_key(grain, day), []).append(day)
    rows: _Rows = {}
    for location in ("a", "b"):
        for key, days in periods.items():
            held = [_units_on(spans, location, _MAPS[map_name](day)) for day in days]  # type: ignore[arg-type]
            if all(units is None for units in held):
                continue
            if metric == "unit_days":
                rows[(location, key)] = float(sum(units for units in held if units is not None))
            elif metric == "mapped_days":
                rows[(location, key)] = float(len(days))
            else:
                units = held[-1] if metric == "ending_units" else held[0]
                if units is not None:
                    rows[(location, key)] = float(units)
    return rows


@pytest.fixture
def make_engine(  # noqa: F811
    executing_sql_client: SqlClient, schema_name: str  # noqa: F811
) -> Iterator[Callable[[_Date, _Date], MetricFlowEngine]]:
    """Builds an engine over `day_map_manifest/` and its tables for the range from `first` to `last`."""
    if executing_sql_client.sql_engine_type is not SqlEngine.POSTGRES:
        pytest.skip("The span read is written for PostgreSQL.")

    def sql_day(day: Optional[_Date]) -> str:
        return "NULL" if day is None else f"CAST('{day.isoformat()}' AS DATE)"

    _create_table(
        executing_sql_client,
        f"{schema_name}.fct_positions",
        "location_id VARCHAR, valid_from DATE, valid_to DATE, on_hand_units INTEGER",
        tuple(f"'{location}', {sql_day(start)}, {sql_day(end)}, {units}" for location, start, end, units in _spans()),
    )
    _create_table(
        executing_sql_client,
        f"{schema_name}.mf_time_spine",
        "ds DATE, fiscal_week VARCHAR, fiscal_period VARCHAR, ly_week_aligned DATE, ly_cal_aligned DATE,"
        " ly_bad_aligned DATE",
        tuple(
            f"{sql_day(day)}, '{_fiscal_week(day)}', '{_fiscal_period(day)}', {sql_day(_ly_week(day))},"
            f" {sql_day(_ly_cal(day))}, {sql_day(_ly_bad(day))}"
            for day in _days(_SPINE_FIRST, _SPINE_LAST)
        ),
    )
    saved = convert_semantic_model.SPAN_RANGE_SQL

    def make(first: _Date, last: _Date) -> MetricFlowEngine:
        convert_semantic_model.SPAN_RANGE_SQL = (sql_day(first), sql_day(last))
        manifest = mf_load_manifest_from_yaml_directory(
            _MANIFEST_DIRECTORY, template_mapping={"source_schema": schema_name}
        )
        return MetricFlowEngine(
            semantic_manifest_lookup=SemanticManifestLookup(manifest),
            sql_client=executing_sql_client,
            column_association_resolver=DunderColumnAssociationResolver(),
            time_source=ConfigurableTimeSource(as_datetime("2026-01-01")),
        )

    try:
        yield make
    finally:
        convert_semantic_model.SPAN_RANGE_SQL = saved


def _query(
    engine: MetricFlowEngine,
    metrics: Sequence[MetricParameter],
    grain: Optional[str],
    optimizations: frozenset[DataflowPlanOptimization],
    read_ons: Sequence[MetricReadOn],
    read_filters: Sequence[MetricReadFilter] = (),
) -> Dict[str, _Rows]:
    """Each requested metric's rows, by output name."""
    group_by_names = ["location"] + ([grain] if grain else [])
    result = engine.query(
        MetricFlowQueryRequest.create(
            metrics=metrics,
            group_by_names=group_by_names,
            dataflow_plan_optimizations=set(optimizations),
            metric_read_ons=read_ons,
            metric_read_filters=read_filters,
        )
    ).result_df
    assert result is not None
    location_index = result.column_name_index("location")
    grain_index = result.column_name_index(grain) if grain else None
    by_metric: Dict[str, _Rows] = {}
    for metric in metrics:
        name = metric.alias or metric.name
        value_index = result.column_name_index(name)
        rows: _Rows = {}
        for row in result.rows:
            if row[value_index] is None:
                continue
            key = str(row[grain_index])[:10] if grain_index is not None else ""
            rows[(str(row[location_index]), key)] = float(str(row[value_index]))
        by_metric[name] = rows
    return by_metric


# (map, first day, last day): plain ranges, ranges across, starting and ending on days that map to none, and the
# ranges around 29 February, on each map.
_RANGES = (
    ("ly_week_ds", _Date(2025, 3, 1), _Date(2025, 4, 30)),
    ("ly_week_ds", _Date(2026, 12, 20), _Date(2027, 1, 15)),
    ("ly_week_ds", _Date(2026, 12, 27), _Date(2027, 1, 20)),
    ("ly_week_ds", _Date(2026, 12, 1), _Date(2027, 1, 2)),
    ("ly_cal_ds", _Date(2025, 2, 15), _Date(2025, 3, 15)),
    ("ly_cal_ds", _Date(2024, 2, 20), _Date(2024, 3, 10)),
    ("ly_cal_ds", _Date(2025, 1, 1), _Date(2025, 12, 31)),
    ("prior_ds", _Date(2024, 2, 20), _Date(2024, 4, 10)),
    ("prior_ds", _Date(2026, 12, 20), _Date(2027, 1, 15)),
)


@_OPTIMIZATIONS
@pytest.mark.parametrize(("map_name", "first", "last"), _RANGES, ids=lambda value: str(value))
def test_a_read_on_mapped_days_returns_the_day_by_day_rows(
    make_engine: Callable[[_Date, _Date], MetricFlowEngine],
    optimizations: frozenset[DataflowPlanOptimization],
    map_name: str,
    first: _Date,
    last: _Date,
) -> None:
    """Each metric alone, at every grain, by location."""
    engine = make_engine(first, last)
    for grain in _GRAINS:
        for metric in _METRICS:
            read_ons = (MetricReadOn.create(map_name, metric),)
            rows = _query(engine, (MetricParameter(metric),), grain, optimizations, read_ons)
            expected = _expected(map_name, first, last, grain, metric)
            assert expected and rows[metric] == expected, (grain, metric)


@_OPTIMIZATIONS
@pytest.mark.parametrize("grain", (None, "metric_time__week"), ids=("whole_range", "by_week"))
def test_last_year_beside_this_year_reads_each_as_it_reads_alone(
    make_engine: Callable[[_Date, _Date], MetricFlowEngine],
    optimizations: frozenset[DataflowPlanOptimization],
    grain: Optional[str],
) -> None:
    """`unit_days` and `unit_days` read on last year's days, under its alias, in one request across week 53."""
    first, last = _Date(2026, 12, 20), _Date(2027, 1, 15)
    engine = make_engine(first, last)
    both = _query(
        engine,
        (MetricParameter("unit_days"), MetricParameter("unit_days", alias="unit_days_ly")),
        grain,
        optimizations,
        (MetricReadOn.create("ly_week_ds", scope="unit_days_ly"),),
    )
    assert both["unit_days_ly"] == _expected("ly_week_ds", first, last, grain, "unit_days")
    alone = _query(engine, (MetricParameter("unit_days"),), grain, optimizations, ())
    assert both["unit_days"] == alone["unit_days"]


@_OPTIMIZATIONS
@pytest.mark.parametrize("grain", (None, "metric_time__week"), ids=("whole_range", "by_week"))
def test_a_derived_input_read_under_two_scopes_reads_as_it_reads_alone(
    make_engine: Callable[[_Date, _Date], MetricFlowEngine],
    optimizations: frozenset[DataflowPlanOptimization],
    grain: Optional[str],
) -> None:
    """A custom metric's shape over `ending_to_average`, its last year beside its change (`node_consolidator.py`)."""
    engine = make_engine(_Date(2025, 2, 15), _Date(2025, 3, 15))

    def entries(*scopes: str) -> Tuple[MetricReadFilter, ...]:
        return tuple(
            MetricReadFilter.create(name, ["{{ Entity('location') }} = 'a'"], parent="ending_to_average", scope=scope)
            for scope in scopes
            for name in ("average_units", "ending_units")
        )

    readings = (MetricParameter("ending_to_average", alias="r"), MetricParameter("ending_to_average_gap", alias="g"))
    read_ons = (MetricReadOn.create("ly_cal_ds", scope="r"), MetricReadOn.create("ly_cal_ds", scope="g"))
    both = _query(engine, readings, grain, optimizations, read_ons, entries("r", "g"))
    for reading, read_on, scope in zip(readings, read_ons, ("r", "g")):
        alone = _query(engine, (reading,), grain, optimizations, (read_on,), entries(scope))
        assert both[scope] == alone[scope]
    assert both["r"]


@_OPTIMIZATIONS
@pytest.mark.parametrize("grain", (None, "metric_time__week"), ids=("whole_range", "by_week"))
def test_a_column_that_does_not_rise_is_refused_by_name(
    make_engine: Callable[[_Date, _Date], MetricFlowEngine],
    optimizations: frozenset[DataflowPlanOptimization],
    grain: Optional[str],
) -> None:
    """`ly_bad_aligned` reads 2025-03-01 on 2026-03-10, after 2025-03-10 the day before."""
    metrics = (MetricParameter("unit_days"),)
    read_ons = (MetricReadOn.create("ly_bad_ds", "unit_days"),)
    engine = make_engine(_Date(2026, 3, 1), _Date(2026, 3, 31))
    with pytest.raises(Exception, match="span_day_from ly_bad_aligned does not rise with the day"):
        _query(engine, metrics, grain, optimizations, read_ons)
    # The same column, over a range where it rises, reads.
    engine = make_engine(_Date(2026, 4, 1), _Date(2026, 4, 30))
    assert _query(engine, metrics, grain, optimizations, read_ons)["unit_days"]


@_OPTIMIZATIONS
@pytest.mark.parametrize("grain", (None, "metric_time__week"), ids=("whole_range", "by_week"))
def test_a_lag_that_does_not_hold_is_refused_by_name(
    make_engine: Callable[[_Date, _Date], MetricFlowEngine],
    optimizations: frozenset[DataflowPlanOptimization],
    grain: Optional[str],
) -> None:
    """`ly_week_narrow_ds` declares `[364, 364]`, but after week 53 its column looks back 371 days.

    The scan is bounded by the declared lag, so it would miss the spans held 365 to 371 days back and return too
    little; the read refuses instead. Before week 53 the lag holds, and the same dimension reads what `ly_week_ds`
    reads.
    """
    metrics = (MetricParameter("unit_days"),)
    engine = make_engine(_Date(2027, 1, 3), _Date(2027, 1, 31))
    with pytest.raises(Exception, match=r"span_day_lag \[364, 364\] of ly_week_aligned does not hold on the day"):
        _query(engine, metrics, grain, optimizations, (MetricReadOn.create("ly_week_narrow_ds", "unit_days"),))
    first, last = _Date(2026, 11, 1), _Date(2026, 11, 30)
    engine = make_engine(first, last)
    narrow = _query(engine, metrics, grain, optimizations, (MetricReadOn.create("ly_week_narrow_ds", "unit_days"),))
    assert narrow["unit_days"] == _expected("ly_week_ds", first, last, grain, "unit_days")


@_OPTIMIZATIONS
@pytest.mark.parametrize("grain", (None, "metric_time__week"), ids=("whole_range", "by_week"))
def test_source_days_off_the_spine_are_refused_by_name(
    make_engine: Callable[[_Date, _Date], MetricFlowEngine],
    optimizations: frozenset[DataflowPlanOptimization],
    grain: Optional[str],
) -> None:
    """The spine starts on 2023-01-01, so 2023-12-20 to 2024-01-31 on last year's calendar days reads 12 it lacks.

    Location `a`'s spans start on 2023-01-01, inside the source days. The read takes its source days from the spine:
    by a grain it would drop the spans that start or end on a day it lacks, and over the whole range it would count
    the missing days as read. It refuses both ways instead, as it does any range whose source days are not all days
    of the spine.
    """
    engine = make_engine(_Date(2023, 12, 20), _Date(2024, 1, 31))
    with pytest.raises(Exception, match="span_day_from ly_cal_aligned reads days that are not all days of the spine"):
        read_ons = (MetricReadOn.create("ly_cal_ds", "unit_days"),)
        _query(engine, (MetricParameter("unit_days"),), grain, optimizations, read_ons)
