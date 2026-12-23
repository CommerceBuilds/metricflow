"""Checks a request's read-on entries. This module is CommerceBuilds' own, added in the fork.

A read-on entry reads a metric, or one input of one parent named by its alias, under one requested metric, on another
time dimension of its fact (@see `metricflow_semantics/query/metric_read_filter.py`, `MetricReadOn`). One that could
not apply as written is a resolution issue naming the entry and the metric, never a silent no-op or a mis-render. An
entry is refused when:

* it names no time dimension;
* its scope is not the output name (alias, else name) of a metric the request asks for;
* it names no metric but carries a parent or an input alias, which only an entry naming a metric can;
* its metric is not in the manifest;
* its parent is not in the manifest, or is not a derived or ratio metric listing the metric as a direct input;
* it names an input alias without a parent, or one under which its parent does not read its metric;

and then, by the walk over every read the request makes (`request_reads`), when:

* it reaches no read: no read of its metric under its scope matches its parent and input alias;
* it reaches a read as an input of a cumulative or conversion metric, which the planners read without the request's
  entries (a read inside a group-by metric is under no requested metric, so no entry reaches it);
* a read it reaches, or any read below one, is a cumulative or conversion metric, or an input read at an offset
  (`offset_window`, `offset_to_grain`): the planners read none of those on another time dimension;
* a simple metric below a read it reaches, other than on its own aggregation time dimension, is on a span model,
  whose read binds the range's own days, unless that time dimension of the span model declares a day map
  (@see `span_day_map.py`), whose read reads the spans on the days it maps to;
* the fact of a simple metric below a read it reaches does not declare the time dimension by that bare name;
* that time dimension's grain is not the grain of the simple metric's own aggregation time dimension, so the grains
  the query may ask `metric_time` at would change;
* a read it reaches, or one below it, is also reached by another read-on entry.

An entry naming a simple metric's own aggregation time dimension reads that metric as it always does.
"""

from __future__ import annotations

import logging
import typing
from typing import Dict, FrozenSet, List, Optional, Sequence, Set, Tuple

from metricflow_semantics.model.semantic_manifest_lookup import SemanticManifestLookup
from metricflow_semantics.query.group_by_item.resolution_path import MetricFlowQueryResolutionPath
from metricflow_semantics.query.issues.issues_base import MetricFlowQueryResolutionIssueSet
from metricflow_semantics.query.issues.parsing.invalid_metric_read_on import InvalidMetricReadOnIssue
from metricflow_semantics.query.metric_read_filter import MetricReadOn
from metricflow_semantics.query.resolver_inputs.query_resolver_inputs import ResolverInputForQuery
from metricflow_semantics.query.validation_rules.base_validation_rule import PostResolutionQueryValidationRule
from metricflow_semantics.query.validation_rules.metric_read_filter_rule import (
    PLANNED,
    MetricRead,
    request_reads,
)
from typing_extensions import override

from metricflow_semantic_interfaces.protocols import WhereFilterIntersection
from metricflow_semantic_interfaces.references import MetricReference
from metricflow_semantic_interfaces.type_enums import DimensionType, MetricType
from metricflow_semantic_interfaces.validations.span_day_map import SpanDayMapError, span_day_map

if typing.TYPE_CHECKING:
    from metricflow_semantics.query.query_resolver import ResolveGroupByItemsResult, ResolveMetricsResult

logger = logging.getLogger(__name__)

# A read below an entry's read, by the requested metric it is under, its metric, its parent and its input alias.
_ReadKey = Tuple[str, str, Optional[str], Optional[str]]


class MetricReadOnValidationRule(PostResolutionQueryValidationRule):
    """Validates the request's read-on entries. @see the module docstring."""

    def __init__(  # noqa: D107
        self,
        manifest_lookup: SemanticManifestLookup,
        resolver_input_for_query: ResolverInputForQuery,
        resolve_group_by_item_result: ResolveGroupByItemsResult,
        resolve_metric_result: ResolveMetricsResult,
        group_by_metric_names: Sequence[str] = (),
    ) -> None:
        super().__init__(
            manifest_lookup=manifest_lookup,
            resolver_input_for_query=resolver_input_for_query,
            resolve_group_by_item_result=resolve_group_by_item_result,
            resolve_metric_result=resolve_metric_result,
        )
        # The metrics the request reads as group-by metrics, in its group-by items and in any filter it resolves.
        self._group_by_metric_names = tuple(group_by_metric_names)

    @override
    def validate_complex_metric_in_resolution_dag(
        self,
        metric_reference: MetricReference,
        resolution_path: MetricFlowQueryResolutionPath,
    ) -> MetricFlowQueryResolutionIssueSet:
        return MetricFlowQueryResolutionIssueSet.empty_instance()

    @override
    def validate_simple_metric_in_resolution_dag(
        self,
        metric_reference: MetricReference,
        resolution_path: MetricFlowQueryResolutionPath,
    ) -> MetricFlowQueryResolutionIssueSet:
        return MetricFlowQueryResolutionIssueSet.empty_instance()

    @override
    def validate_query_in_resolution_dag(
        self,
        metrics_in_query: Sequence[MetricReference],
        where_filter_intersection: WhereFilterIntersection,
        resolution_path: MetricFlowQueryResolutionPath,
    ) -> MetricFlowQueryResolutionIssueSet:
        metric_read_ons = self._resolver_input_for_query.metric_read_ons
        if len(metric_read_ons) == 0:
            return MetricFlowQueryResolutionIssueSet.empty_instance()

        requested_output_names = frozenset(
            metric_spec.alias or metric_spec.element_name for metric_spec in self._resolve_metric_result.metric_specs
        )
        reasons: List[Optional[str]] = [
            self._reason_refused(entry, requested_output_names) for entry in metric_read_ons
        ]
        # Only entries naming what exists are walked: the walk follows the metrics they name.
        if all(reason is None for reason in reasons):
            reads = request_reads(
                self._manifest_lookup, self._resolve_metric_result.metric_specs, self._group_by_metric_names
            )
            targets = [self._targets(entry, reads) for entry in metric_read_ons]
            reasons = [
                self._reason_unfit(entry, entry_targets) for entry, entry_targets in zip(metric_read_ons, targets)
            ]
            if all(reason is None for reason in reasons):
                reasons = self._reasons_overlapping(metric_read_ons, targets)

        issues = [
            InvalidMetricReadOnIssue.from_parameters(
                metric_read_on=entry, reason=reason, query_resolution_path=resolution_path
            )
            for entry, reason in zip(metric_read_ons, reasons)
            if reason is not None
        ]
        if len(issues) == 0:
            return MetricFlowQueryResolutionIssueSet.empty_instance()
        return MetricFlowQueryResolutionIssueSet(issues=tuple(issues))

    def _reason_refused(self, entry: MetricReadOn, requested_output_names: FrozenSet[str]) -> Optional[str]:
        """Why the entry cannot apply as written, naming it; None if it can."""
        metric_lookup = self._manifest_lookup.metric_lookup
        known_metrics = metric_lookup.metric_references
        described = _describe(entry)

        if len(entry.time_dimension) == 0:
            return f"{described} names no time dimension"
        if entry.scope not in requested_output_names:
            return f"the scope {entry.scope!r} of {described} is not a requested metric's output name"
        metric_name = entry.metric
        if metric_name is None:
            if entry.parent is not None or entry.input_alias is not None:
                return (
                    f"{described} names no metric, so it reads the requested metric {entry.scope!r} itself, and"
                    " cannot carry a parent or an input alias"
                )
            return None
        if MetricReference(element_name=metric_name) not in known_metrics:
            return f"metric {metric_name!r} of {described} is not in the manifest"

        parent_name = entry.parent
        if parent_name is None:
            if entry.input_alias is not None:
                return f"{described} names the input alias {entry.input_alias!r} without a parent"
            return None
        parent_reference = MetricReference(element_name=parent_name)
        if parent_reference not in known_metrics:
            return f"the parent {parent_name!r} of {described} is not in the manifest"
        parent = metric_lookup.get_metric(parent_reference)
        if parent.type not in (MetricType.DERIVED, MetricType.RATIO) or metric_name not in tuple(
            input_metric.name for input_metric in parent.input_metrics
        ):
            return f"metric {parent_name!r} does not read metric {metric_name!r} as a direct input"
        if entry.input_alias is not None and not any(
            input_metric.name == metric_name and input_metric.alias == entry.input_alias
            for input_metric in parent.input_metrics
        ):
            return (
                f"metric {parent_name!r} does not read metric {metric_name!r} under the input alias"
                f" {entry.input_alias!r}"
            )
        return None

    @staticmethod
    def _targets(entry: MetricReadOn, reads: FrozenSet[MetricRead]) -> Tuple[MetricRead, ...]:
        """The reads the entry names, in a stable order."""
        return tuple(
            sorted(
                (
                    read
                    for read in reads
                    if read.scope is not None
                    and entry.names_read(read.metric, read.parent, read.input_alias, read.scope)
                ),
                key=lambda read: (read.metric, read.parent or "", read.input_alias or "", read.kind),
            )
        )

    def _reason_unfit(self, entry: MetricReadOn, targets: Sequence[MetricRead]) -> Optional[str]:
        """Why the entry reaches no read, or a read it cannot be applied to, naming it; None if it can."""
        described = _describe(entry)
        if len(targets) == 0:
            return f"{described} reaches no read: the request never reads a metric as the entry names it"
        for read in targets:
            if read.kind != PLANNED:
                return (
                    f"{described} reaches metric {read.metric!r} as an input of the cumulative or conversion metric"
                    f" {read.parent!r}, which is never read on another time dimension"
                )
        for read in targets:
            reason = self._reason_at_offset(described, read) or self._reason_below(entry, read.metric, set())
            if reason is not None:
                return reason
        return None

    def _reason_at_offset(self, described: str, read: MetricRead) -> Optional[str]:
        """Why the read itself, as its parent's input, cannot be read on another time dimension; None if it can."""
        if read.parent is None:
            return None
        parent = self._manifest_lookup.metric_lookup.get_metric(MetricReference(element_name=read.parent))
        for input_metric in parent.input_metrics:
            if input_metric.name != read.metric or input_metric.alias != read.input_alias:
                continue
            if input_metric.offset_window is not None or input_metric.offset_to_grain is not None:
                return (
                    f"{described} reaches metric {read.metric!r}, which {read.parent!r} reads at an offset, which is"
                    " never read on another time dimension"
                )
        return None

    def _reason_below(self, entry: MetricReadOn, metric_name: str, seen: Set[str]) -> Optional[str]:
        """Why `metric_name`, or a metric below it, cannot be read on the entry's time dimension; None if it can."""
        described = _describe(entry)
        if metric_name in seen:
            return None
        seen.add(metric_name)
        metric = self._manifest_lookup.metric_lookup.get_metric(MetricReference(element_name=metric_name))
        if metric.type in (MetricType.CUMULATIVE, MetricType.CONVERSION):
            return (
                f"{described} reaches the {metric.type.value} metric {metric_name!r}, which is never read on another"
                " time dimension"
            )
        if metric.type in (MetricType.DERIVED, MetricType.RATIO):
            for input_metric in metric.input_metrics:
                if input_metric.offset_window is not None or input_metric.offset_to_grain is not None:
                    return (
                        f"{described} reaches metric {input_metric.name!r}, which {metric_name!r} reads at an offset,"
                        " which is never read on another time dimension"
                    )
                reason = self._reason_below(entry, input_metric.name, seen)
                if reason is not None:
                    return reason
            return None
        return self._reason_simple(entry, metric_name)

    def _reason_simple(self, entry: MetricReadOn, metric_name: str) -> Optional[str]:
        """Why the simple metric `metric_name` cannot be read on the entry's time dimension; None if it can."""
        described = _describe(entry)
        time_dimension_name = entry.time_dimension
        manifest_object_lookup = self._manifest_lookup.manifest_object_lookup
        simple_metric_input = manifest_object_lookup.simple_metric_name_to_input[metric_name]
        # Its own aggregation time dimension: the metric is read as it always is (`effective_read_on`), so nothing
        # below applies, a span model's read included.
        if simple_metric_input.agg_time_dimension_name == time_dimension_name:
            return None
        semantic_model = manifest_object_lookup.model_id_to_lookup[simple_metric_input.model_id].semantic_model
        if any(dimension.validity_params is not None for dimension in semantic_model.dimensions):
            # FORK: unless the dimension declares a day map, whose read reads the spans on the days it maps to. The
            # checks below still apply to it.
            try:
                mapped = span_day_map(semantic_model, time_dimension_name) is not None
            except SpanDayMapError as error:
                return f"{described} reaches the simple metric {metric_name!r} on a span model: {error}"
            if not mapped:
                return (
                    f"{described} reaches the simple metric {metric_name!r} on the span model {semantic_model.name!r},"
                    " whose read binds the range's own days"
                )
        declared = [
            dimension
            for dimension in semantic_model.dimensions
            if dimension.name == time_dimension_name and dimension.type is DimensionType.TIME
        ]
        if len(declared) == 0:
            return (
                f"{described} reaches the simple metric {metric_name!r}, whose semantic model"
                f" {semantic_model.name!r} declares no time dimension {time_dimension_name!r}"
            )
        grain = declared[0].type_params.time_granularity if declared[0].type_params is not None else None
        if grain is not simple_metric_input.agg_time_dimension_grain:
            return (
                f"{described} reaches the simple metric {metric_name!r}, whose own time dimension"
                f" {simple_metric_input.agg_time_dimension_name!r} is at the grain"
                f" {simple_metric_input.agg_time_dimension_grain.value!r}, and {time_dimension_name!r} of"
                f" {semantic_model.name!r} is at {grain.value if grain is not None else None!r}"
            )
        return None

    def _reasons_overlapping(
        self, metric_read_ons: Sequence[MetricReadOn], targets: Sequence[Sequence[MetricRead]]
    ) -> List[Optional[str]]:
        """For each entry, why it names a read another entry also reaches; None if no other one does."""
        covered = [self._covered(entry_targets) for entry_targets in targets]
        reasons: List[Optional[str]] = []
        for index, entry in enumerate(metric_read_ons):
            others = [
                metric_read_ons[other]
                for other in range(len(metric_read_ons))
                if other != index and len(covered[index] & covered[other]) > 0
            ]
            if len(others) == 0:
                reasons.append(None)
                continue
            reasons.append(
                f"{_describe(entry)} reaches a read that {', '.join(_describe(other) for other in others)} also"
                " reaches: one read is read on one time dimension"
            )
        return reasons

    def _covered(self, targets: Sequence[MetricRead]) -> FrozenSet[_ReadKey]:
        """The reads the entry's reads and every read below them make, each by its scope, metric, parent and alias."""
        metric_lookup = self._manifest_lookup.metric_lookup
        covered: Dict[_ReadKey, None] = {}

        def walk(scope: str, metric_name: str, parent: Optional[str], input_alias: Optional[str]) -> None:
            key = (scope, metric_name, parent, input_alias)
            if key in covered:
                return
            covered[key] = None
            metric = metric_lookup.get_metric(MetricReference(element_name=metric_name))
            if metric.type in (MetricType.DERIVED, MetricType.RATIO):
                for input_metric in metric.input_metrics:
                    walk(scope, input_metric.name, metric_name, input_metric.alias)

        for read in targets:
            if read.scope is not None:
                walk(read.scope, read.metric, read.parent, read.input_alias)
        return frozenset(covered)


def _describe(entry: MetricReadOn) -> str:
    """The entry, named by its time dimension, what it reads and what limits it."""
    parts = [f"the read-on entry on {entry.time_dimension!r}"]
    if entry.metric is not None:
        parts.append(f"for metric {entry.metric!r}")
    if entry.parent is not None:
        parts.append(f"under parent {entry.parent!r}")
    if entry.input_alias is not None:
        parts.append(f"as its input {entry.input_alias!r}")
    parts.append(f"scoped to {entry.scope!r}")
    return " ".join(parts)
