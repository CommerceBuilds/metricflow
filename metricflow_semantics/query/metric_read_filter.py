"""The fork's request-time filter on one metric's read. This module is CommerceBuilds' own, added in the fork.

A request may carry `MetricReadFilter` entries (`MetricFlowQueryRequest.metric_read_filters`). Each entry adds
where-filter templates to a read of one metric, M:

* `parent=None`: wherever M is read, requested or as any metric's input. `parent=P`: only where M is read as a direct
  input of P.
* `scope=None`: under every requested metric. `scope=S`: only under the requested metric whose output name (its alias,
  else its name) is S.
* `input_alias=A`: only where M is read as P's input under the alias A, which tells apart two inputs of P that read
  the same metric. It needs a parent.
* `own=True`: the templates join M's own definition filter instead, wherever M is read. Such an entry names a simple
  metric and carries no parent, input alias or scope.

A request may also read a metric on another time dimension of its fact (`MetricReadOn`): under one requested metric,
the read of M, or of M as one input of P named by its alias, and every read below it, aggregate on that dimension. Such
a read is planned as the same read of a manifest copy whose simple metrics aggregate on that dimension would be.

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
    # The alias the parent reads this input under, when the parent reads the metric under more than one.
    input_alias: Optional[str] = None

    @staticmethod
    def create(  # noqa: D102
        metric: str,
        where_sql_templates: Iterable[str],
        parent: Optional[str] = None,
        scope: Optional[str] = None,
        own: bool = False,
        input_alias: Optional[str] = None,
    ) -> MetricReadFilter:
        return MetricReadFilter(
            metric=metric,
            where_sql_templates=tuple(where_sql_templates),
            parent=parent,
            scope=scope,
            own=own,
            input_alias=input_alias,
        )


@dataclass(frozen=True)
class MetricReadOn(SerializableDataclass):
    """One entry: under requested `scope`, a read and every read below it aggregate on `time_dimension`.

    `metric=None` names the requested metric itself, so its whole tree is read on the dimension. `metric=M` names the
    reads of M under the scope, limited by `parent` and `input_alias` as a `MetricReadFilter` is. `time_dimension` is
    the bare name of a time dimension that the fact of every simple metric below the read declares, at the grain of
    that metric's own aggregation time dimension. A simple metric whose own aggregation time dimension it is reads as
    it always does.
    """

    time_dimension: str
    scope: str
    metric: Optional[str] = None
    parent: Optional[str] = None
    input_alias: Optional[str] = None

    @staticmethod
    def create(  # noqa: D102
        time_dimension: str,
        scope: str,
        metric: Optional[str] = None,
        parent: Optional[str] = None,
        input_alias: Optional[str] = None,
    ) -> MetricReadOn:
        return MetricReadOn(
            time_dimension=time_dimension, scope=scope, metric=metric, parent=parent, input_alias=input_alias
        )

    def names_read(self, metric: str, parent: Optional[str], input_alias: Optional[str], scope: str) -> bool:
        """Whether this entry names the read of `metric` as `parent`'s input under `input_alias`, under `scope`.

        `parent=None` is a requested metric's own read. An entry without a metric names only that read.
        """
        if self.scope != scope:
            return False
        if self.metric is None:
            return parent is None
        return (
            self.metric == metric
            and (self.parent is None or self.parent == parent)
            and (self.input_alias is None or self.input_alias == input_alias)
        )


def read_on_for(
    metric_read_ons: Sequence[MetricReadOn],
    metric: str,
    parent: Optional[str],
    input_alias: Optional[str],
    scope: Optional[str],
) -> Optional[str]:
    """The time dimension an entry names for this read, or None. Parsing refuses two entries naming one read."""
    if scope is None:
        return None
    for entry in metric_read_ons:
        if entry.names_read(metric, parent, input_alias, scope):
            return entry.time_dimension
    return None


def read_filter_templates(
    metric_read_filters: Sequence[MetricReadFilter],
    metric: str,
    parent: Optional[str],
    scope: Optional[str],
    input_alias: Optional[str] = None,
) -> Tuple[str, ...]:
    """The templates the read entries add to a read of `metric` as an input of `parent` under requested `scope`.

    `parent=None` is a requested metric's own read: only entries without a parent apply to it. `input_alias` is the
    alias the parent reads the input under: an entry naming one applies only to that input.
    """
    return tuple(
        template
        for entry in metric_read_filters
        if not entry.own
        and entry.metric == metric
        and (entry.parent is None or entry.parent == parent)
        and (entry.input_alias is None or entry.input_alias == input_alias)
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


def scope_names(
    metric_read_filters: Sequence[MetricReadFilter], metric_read_ons: Sequence[MetricReadOn] = ()
) -> FrozenSet[str]:
    """The requested metrics' output names that read entries and read-on entries are scoped to."""
    return frozenset(
        entry.scope for entry in metric_read_filters if not entry.own and entry.scope is not None
    ) | frozenset(entry.scope for entry in metric_read_ons)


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
    input_metrics: Callable[[str], Sequence[Tuple[str, Optional[str]]]],
    metric_read_ons: Sequence[MetricReadOn] = (),
    input_alias: Optional[str] = None,
) -> bool:
    """Whether an entry scoped to `scope` filters this read of `metric` (as an input of `parent`) or a read below it.

    A read-on entry scoped to `scope` counts as such an entry: the read it names is planned on another time dimension.
    Only then does the read differ from the same read outside the scope, so only then does it carry the scope as its
    identity. `input_metrics` gives a metric's direct inputs, each as (name, alias); none for a metric without inputs.
    `input_alias` is the alias `parent` reads `metric` under.
    """
    scoped_entries = tuple(entry for entry in metric_read_filters if not entry.own and entry.scope == scope)
    scoped_read_ons = tuple(entry for entry in metric_read_ons if entry.scope == scope)
    if len(scoped_entries) == 0 and len(scoped_read_ons) == 0:
        return False

    def _applies(current_metric: str, current_parent: Optional[str], current_alias: Optional[str]) -> bool:
        if any(
            entry.metric == current_metric
            and (entry.parent is None or entry.parent == current_parent)
            and (entry.input_alias is None or entry.input_alias == current_alias)
            for entry in scoped_entries
        ):
            return True
        if any(entry.names_read(current_metric, current_parent, current_alias, scope) for entry in scoped_read_ons):
            return True
        return any(
            _applies(input_name, current_metric, alias) for input_name, alias in input_metrics(current_metric)
        )

    return _applies(metric, parent, input_alias)
