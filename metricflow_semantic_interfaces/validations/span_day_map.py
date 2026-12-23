"""FORK: this module is the CommerceBuilds fork's own (CommerceBuilds/metricflow), not upstream's.

A span model's time dimension may declare, in its `config.meta`, the day each day of the range reads the spans on: a
DAY MAP. A read-on entry on that dimension (`MetricReadOn`) then reads the span model on those days, counting only the
days of the range that map to one (`metricflow/dataset/convert_semantic_model.py` → `span_periods_sql`). Without a map,
a span model is never read on another time dimension: its read binds the range's own days.

Exactly one of the two keys says where a day `d` of the range reads:

  span_day_shift   a fixed shift: `d` reads `d - shift`, and every day maps. An integer, or one bound parameter of the
                   embedding service (`:abp_prior_period_shift_days`), rendered `CAST(:<name> AS INTEGER)`.
  span_day_from    a column of the day spine, on `d`'s row: the day `d` reads, or NULL when it reads none (e.g.
                   `ly_week_aligned_date`). It must rise strictly with the day over the days it maps, which the read
                   checks, refusing a column that does not by name.

and with `span_day_from`, `span_day_lag` gives the fewest and the most days that column ever looks back from `d`, as
`[min, max]`. The read bounds its scan of the spans by them, as two constants the database can estimate, and clips to
the exact days after it. A day that looks back outside them is refused by the read, naming the column.

The map's dimension is dated as the model's own aggregation time dimension is: it has the same expression, because a
span read's rows are dated by the day spine's row for their period, in this year's days.

`span_day_map` is the one parser: the validation rule (`semantic_models.py`), the read-on rule, the source node
builder and the converter all read a map through it.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Optional, Tuple

from metricflow_semantic_interfaces.protocols.dimension import Dimension
from metricflow_semantic_interfaces.protocols.semantic_model import SemanticModel
from metricflow_semantic_interfaces.type_enums import DimensionType

SPAN_DAY_SHIFT_META = "span_day_shift"
SPAN_DAY_FROM_META = "span_day_from"
SPAN_DAY_LAG_META = "span_day_lag"
SPAN_DAY_MAP_META_KEYS = (SPAN_DAY_SHIFT_META, SPAN_DAY_FROM_META, SPAN_DAY_LAG_META)

_IDENTIFIER = re.compile(r"^[a-z_][a-z0-9_]*$")
_BOUND_PARAMETER = re.compile(r"^:abp_[a-z0-9_]+$")


class SpanDayMapError(ValueError):
    """FORK: a day map declared so that a span read on it could not be exact, refused by its model and dimension."""


@dataclass(frozen=True)
class SpanDayMap:
    """FORK: the day each day of the range reads a span model's spans on (@see the module docstring).

    Exactly one of `shift_sql` and `from_column` is set.
      shift_sql     an integer SQL expression: the day `d` reads `d - shift_sql`.
      from_column   the day spine's column naming the day `d` reads, or NULL when it reads none.
      lag           with `from_column`: the fewest and the most days it looks back, `(min, max)`.
    """

    dimension_name: str
    shift_sql: Optional[str] = None
    from_column: Optional[str] = None
    lag: Tuple[int, int] = (0, 0)


def _meta(dimension: Dimension) -> Mapping[str, object]:
    if dimension.config is None or dimension.config.meta is None:
        return {}
    return dict(dimension.config.meta)


def declares_span_day_map(dimension: Dimension) -> bool:
    """FORK: whether the dimension's `config.meta` holds any key of a day map, well formed or not."""
    return any(key in _meta(dimension) for key in SPAN_DAY_MAP_META_KEYS)


def span_day_map(semantic_model: SemanticModel, dimension_name: str) -> Optional[SpanDayMap]:
    """FORK: the day map the model's dimension `dimension_name` declares, or None when it declares none.

    Raises `SpanDayMapError`, naming the model and the dimension, for a map that is declared but malformed.
    """
    dimension = next((dim for dim in semantic_model.dimensions if dim.name == dimension_name), None)
    if dimension is None or not declares_span_day_map(dimension):
        return None
    described = f"The day map on dimension {dimension_name!r} of semantic model {semantic_model.name!r}"
    meta = _meta(dimension)
    if not any(dim.validity_params is not None for dim in semantic_model.dimensions):
        raise SpanDayMapError(f"{described} is declared on a model with no validity window: only a span model has one.")
    if dimension.type is not DimensionType.TIME:
        raise SpanDayMapError(f"{described} is declared on a dimension that is not a time dimension.")
    if dimension.validity_params is not None:
        raise SpanDayMapError(f"{described} is declared on one of the model's validity dimensions.")
    agg_time_dimension_name = semantic_model.defaults.agg_time_dimension if semantic_model.defaults else None
    if agg_time_dimension_name == dimension_name:
        raise SpanDayMapError(f"{described} is declared on the model's own aggregation time dimension.")
    agg_time_dimension = next((dim for dim in semantic_model.dimensions if dim.name == agg_time_dimension_name), None)
    if agg_time_dimension is None or (dimension.expr or dimension.name) != (
        agg_time_dimension.expr or agg_time_dimension.name
    ):
        raise SpanDayMapError(
            f"{described} is on a dimension whose expression is not that of the model's own aggregation time"
            f" dimension {agg_time_dimension_name!r}: a span read's rows are dated by the day spine in the range's"
            " own days, so a mapped dimension is dated as that one is."
        )
    shift = meta.get(SPAN_DAY_SHIFT_META)
    from_column = meta.get(SPAN_DAY_FROM_META)
    lag = meta.get(SPAN_DAY_LAG_META)
    if (shift is None) == (from_column is None):
        how_many = "both" if shift is not None else "neither"
        raise SpanDayMapError(
            f"{described} declares {how_many} of `{SPAN_DAY_SHIFT_META}` and `{SPAN_DAY_FROM_META}`: it declares"
            " exactly one."
        )
    if shift is not None:
        if lag is not None:
            raise SpanDayMapError(f"{described} declares `{SPAN_DAY_LAG_META}` with a shift, which needs none.")
        if isinstance(shift, int) and not isinstance(shift, bool):
            return SpanDayMap(dimension_name=dimension_name, shift_sql=str(shift))
        if isinstance(shift, str) and _BOUND_PARAMETER.fullmatch(shift):
            return SpanDayMap(dimension_name=dimension_name, shift_sql=f"CAST({shift} AS INTEGER)")
        raise SpanDayMapError(
            f"{described} shifts by {shift!r}: a shift is an integer or one bound parameter such as"
            " `:abp_prior_period_shift_days`."
        )
    if not isinstance(from_column, str) or not _IDENTIFIER.fullmatch(from_column):
        raise SpanDayMapError(
            f"{described} reads from {from_column!r}: `{SPAN_DAY_FROM_META}` is the name of a day spine column."
        )
    if (
        not isinstance(lag, (list, tuple))
        or len(lag) != 2
        or not all(isinstance(days, int) and not isinstance(days, bool) for days in lag)
        or not 0 <= lag[0] <= lag[1]
    ):
        raise SpanDayMapError(
            f"{described} declares `{SPAN_DAY_LAG_META}` as {lag!r}: it is `[min, max]`, the fewest and the most days"
            f" `{from_column}` looks back, two integers with 0 <= min <= max."
        )
    return SpanDayMap(dimension_name=dimension_name, from_column=from_column, lag=(lag[0], lag[1]))
