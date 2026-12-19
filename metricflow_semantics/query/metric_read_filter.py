"""The fork's request-time filter on one metric's read. This module is CommerceBuilds' own, added in the fork.

A request may carry `MetricReadFilter` entries (`MetricFlowQueryRequest.metric_read_filters`). Each entry adds
where-filter templates to a read of one metric, M:

* `parent=None`: wherever M is read, requested or as any metric's input. `parent=P`: only where M is read as a direct
  input of P.
* `scope=None`: under every requested metric. `scope=S`: only under the requested metric whose output name (its alias,
  else its name) is S.
* `own=True`: the templates join M's own definition filter instead, wherever M is read. Such an entry names a simple
  metric and carries no parent or scope.

A request read entry's templates are applied where a derived metric's YAML filter on that input is, so a read under an
entry renders as the same read of a manifest copy whose input carried that filter would. The entries travel with the
request through the parser, the query spec and the planners; nothing about them is held anywhere else.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import Callable, FrozenSet, Optional, Tuple

from metricflow_semantic_interfaces.dataclass_serialization import SerializableDataclass
from metricflow_semantic_interfaces.implementations.filters.where_filter import (
    PydanticWhereFilter,
    PydanticWhereFilterIntersection,
)


@dataclass(frozen=True)
class MetricReadFilter(SerializableDataclass):
    """One entry: filter templates for a read of `metric`, limited by `parent` and `scope`, or onto its own filter."""

    metric: str
    where_sql_templates: Tuple[str, ...]
    parent: Optional[str] = None
    scope: Optional[str] = None
    own: bool = False

    @staticmethod
    def create(  # noqa: D102
        metric: str,
        where_sql_templates: Iterable[str],
        parent: Optional[str] = None,
        scope: Optional[str] = None,
        own: bool = False,
    ) -> MetricReadFilter:
        return MetricReadFilter(
            metric=metric,
            where_sql_templates=tuple(where_sql_templates),
            parent=parent,
            scope=scope,
            own=own,
        )


def read_filter_templates(
    metric_read_filters: Sequence[MetricReadFilter], metric: str, parent: Optional[str], scope: Optional[str]
) -> Tuple[str, ...]:
    """The templates the read entries add to a read of `metric` as an input of `parent` under requested `scope`.

    `parent=None` is a requested metric's own read: only entries without a parent apply to it.
    """
    return tuple(
        template
        for entry in metric_read_filters
        if not entry.own
        and entry.metric == metric
        and (entry.parent is None or entry.parent == parent)
        and (entry.scope is None or entry.scope == scope)
        for template in entry.where_sql_templates
    )


def all_read_filter_templates(metric_read_filters: Sequence[MetricReadFilter], metric: str) -> Tuple[str, ...]:
    """Every template any read entry adds to `metric`, whatever its parent or scope: what parsing must resolve."""
    return tuple(
        template
        for entry in metric_read_filters
        if not entry.own and entry.metric == metric
        for template in entry.where_sql_templates
    )


def own_filter_templates(metric_read_filters: Sequence[MetricReadFilter], metric: str) -> Tuple[str, ...]:
    """The templates the own entries add to `metric`'s own definition filter."""
    return tuple(
        template
        for entry in metric_read_filters
        if entry.own and entry.metric == metric
        for template in entry.where_sql_templates
    )


def scope_names(metric_read_filters: Sequence[MetricReadFilter]) -> FrozenSet[str]:
    """The requested metrics' output names that read entries are scoped to."""
    return frozenset(entry.scope for entry in metric_read_filters if not entry.own and entry.scope is not None)


def as_where_filter_intersection(templates: Sequence[str]) -> Optional[PydanticWhereFilterIntersection]:
    """The templates as one where-filter intersection, or None when there are none."""
    if len(templates) == 0:
        return None
    return PydanticWhereFilterIntersection(
        where_filters=[PydanticWhereFilter(where_sql_template=template) for template in templates]
    )


def scope_applies_at_or_below(
    metric_read_filters: Sequence[MetricReadFilter],
    metric: str,
    parent: Optional[str],
    scope: str,
    input_metric_names: Callable[[str], Sequence[str]],
) -> bool:
    """Whether an entry scoped to `scope` filters this read of `metric` (as an input of `parent`) or a read below it.

    Only then does the read differ from the same read outside the scope, so only then does it carry the scope as its
    identity. `input_metric_names` gives a metric's direct inputs (none for a metric without inputs).
    """
    scoped_entries = tuple(entry for entry in metric_read_filters if not entry.own and entry.scope == scope)
    if len(scoped_entries) == 0:
        return False

    def _applies(current_metric: str, current_parent: Optional[str]) -> bool:
        if any(
            entry.metric == current_metric and (entry.parent is None or entry.parent == current_parent)
            for entry in scoped_entries
        ):
            return True
        return any(_applies(input_name, current_metric) for input_name in input_metric_names(current_metric))

    return _applies(metric, parent)
