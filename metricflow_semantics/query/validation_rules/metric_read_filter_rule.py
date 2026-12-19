"""Checks a request's filter entries on single metric reads. This module is CommerceBuilds' own, added in the fork.

An entry that could not apply as written is a resolution issue naming its metric, never a silent no-op or a
mis-render (@see `metricflow_semantics/query/metric_read_filter.py`). An entry is refused when:

* it carries no filter template;
* its metric is not in the manifest;
* it is an own entry with a parent or a scope, or on a metric that is not simple;
* its parent is not in the manifest, or is not a derived or ratio metric listing the metric as a direct input;
* its scope is not the output name (alias, else name) of a metric the request asks for;

and then, by one walk over every read the request makes (`_reads`), when:

* it reaches no read: no read of its metric in the request matches its parent and scope;
* it is a read entry reaching a read of its metric as a cumulative or conversion metric's input, where the planner
  applies no read entry;
* it is an own entry whose metric is read as a conversion metric's conversion input, which the resolution DAG does
  not hold and whose read never takes an own filter, wherever else the metric is read;
* it reaches a read inside a metric read as a group-by metric (in a group-by item or a filter, or in a filter of a
  metric read inside another group-by metric), whose subquery is planned without the request's entries.
"""

from __future__ import annotations

import logging
import typing
from dataclasses import dataclass
from typing import FrozenSet, List, Optional, Sequence, Set

from metricflow_semantics.model.semantic_manifest_lookup import SemanticManifestLookup
from metricflow_semantics.model.semantics.metric_lookup import MetricLookup
from metricflow_semantics.query.group_by_item.resolution_path import MetricFlowQueryResolutionPath
from metricflow_semantics.query.issues.issues_base import MetricFlowQueryResolutionIssueSet
from metricflow_semantics.query.issues.parsing.invalid_metric_read_filter import InvalidMetricReadFilterIssue
from metricflow_semantics.query.metric_read_filter import MetricReadFilter
from metricflow_semantics.query.resolver_inputs.query_resolver_inputs import ResolverInputForQuery
from metricflow_semantics.query.validation_rules.base_validation_rule import PostResolutionQueryValidationRule
from typing_extensions import override

from metricflow_semantic_interfaces.protocols import Metric, WhereFilterIntersection
from metricflow_semantic_interfaces.references import MetricReference
from metricflow_semantic_interfaces.type_enums import MetricType

if typing.TYPE_CHECKING:
    from metricflow_semantics.query.query_resolver import ResolveGroupByItemsResult, ResolveMetricsResult

logger = logging.getLogger(__name__)


# The kinds of read `_reads` finds. Only a planned read takes read entries; own entries also reach the cumulative and
# conversion inputs the resolution DAG holds.
_PLANNED = "planned"
_CUMULATIVE_OR_CONVERSION_INPUT = "cumulative or conversion input"
_CONVERSION_METRIC_INPUT = "conversion metric input"
_IN_GROUP_BY_METRIC = "in a group-by metric"


@dataclass(frozen=True)
class _Read:
    """One read of `metric` the request makes: as an input of `parent` (None if requested), under `scope`."""

    metric: str
    parent: Optional[str]
    scope: Optional[str]
    kind: str


class MetricReadFilterValidationRule(PostResolutionQueryValidationRule):
    """Validates the request's filter entries on single metric reads. @see the module docstring."""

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
        metric_read_filters = self._resolver_input_for_query.metric_read_filters
        if len(metric_read_filters) == 0:
            return MetricFlowQueryResolutionIssueSet.empty_instance()

        requested_output_names = frozenset(
            metric_spec.alias or metric_spec.element_name for metric_spec in self._resolve_metric_result.metric_specs
        )
        reasons = [self._reason_refused(entry, requested_output_names) for entry in metric_read_filters]
        # Only entries naming what exists are walked: the walk follows the metrics they name.
        if all(reason is None for reason in reasons):
            reads = self._reads()
            reasons = [self._reason_unread(entry, reads) for entry in metric_read_filters]
        issues: List[InvalidMetricReadFilterIssue] = []
        for metric_read_filter, reason in zip(metric_read_filters, reasons):
            if reason is not None:
                issues.append(
                    InvalidMetricReadFilterIssue.from_parameters(
                        metric_read_filter=metric_read_filter,
                        reason=reason,
                        query_resolution_path=resolution_path,
                    )
                )
        if len(issues) == 0:
            return MetricFlowQueryResolutionIssueSet.empty_instance()
        return MetricFlowQueryResolutionIssueSet(issues=tuple(issues))

    def _reason_refused(
        self, metric_read_filter: MetricReadFilter, requested_output_names: FrozenSet[str]
    ) -> Optional[str]:
        """Why the entry cannot apply as written, naming the metric; None if it can."""
        metric_lookup = self._manifest_lookup.metric_lookup
        known_metrics = metric_lookup.metric_references
        metric_name = metric_read_filter.metric

        if len(metric_read_filter.where_sql_templates) == 0:
            return f"the entry on metric {metric_name!r} carries no filter template"
        if MetricReference(element_name=metric_name) not in known_metrics:
            return f"metric {metric_name!r} is not in the manifest"

        if metric_read_filter.own:
            if metric_read_filter.parent is not None or metric_read_filter.scope is not None:
                return f"an own-filter entry on metric {metric_name!r} cannot carry a parent or a scope"
            metric_type = metric_lookup.get_metric(MetricReference(element_name=metric_name)).type
            if metric_type is not MetricType.SIMPLE:
                return f"an own-filter entry needs a simple metric, and metric {metric_name!r} is {metric_type.value}"
            return None

        parent_name = metric_read_filter.parent
        if parent_name is not None:
            parent_reference = MetricReference(element_name=parent_name)
            if parent_reference not in known_metrics:
                return f"the parent {parent_name!r} of metric {metric_name!r} is not in the manifest"
            parent = metric_lookup.get_metric(parent_reference)
            if parent.type not in (MetricType.DERIVED, MetricType.RATIO) or metric_name not in tuple(
                input_metric.name for input_metric in parent.input_metrics
            ):
                return f"metric {parent_name!r} does not read metric {metric_name!r} as a direct input"

        scope = metric_read_filter.scope
        if scope is not None and scope not in requested_output_names:
            return f"the scope {scope!r} of the entry on metric {metric_name!r} is not a requested metric's output name"
        return None

    def _reads(self) -> FrozenSet[_Read]:
        """Every read the request makes, as the planners make them, each with its kind.

        A requested metric is read under its output name as its scope, and its inputs under the same scope, down
        through derived and ratio metrics. A cumulative or conversion metric's inputs are read where no read entry
        applies. A group-by metric's subquery is planned without the request's entries, so it is walked without a
        scope and every read in it is marked as such. That subquery is parsed on its own, so the group-by metrics its
        metrics' own and input filters name are not among the request's: they are found here, and walked the same way.
        """
        reads: Set[_Read] = set()
        metric_lookup = self._manifest_lookup.metric_lookup
        custom_granularity_names = self._manifest_lookup.semantic_model_lookup.custom_granularity_names

        def group_by_metrics_in_filters(metric: Metric) -> List[str]:
            """The metrics named as group-by metrics in a metric's own filter and its inputs' filters."""
            filters = [metric.filter] + [
                metric_input.filter
                for metric_input in MetricLookup.metric_inputs(metric, include_conversion_metric_input=True)
            ]
            return [
                metric_call.metric_reference.element_name
                for filter_intersection in filters
                if filter_intersection is not None
                for where_filter in filter_intersection.where_filters
                for metric_call in where_filter.call_parameter_sets(custom_granularity_names).metric_call_parameter_sets
            ]

        def walk(metric_name: str, parent: Optional[str], scope: Optional[str], kind: str) -> None:
            read = _Read(metric=metric_name, parent=parent, scope=scope, kind=kind)
            if read in reads:
                return
            reads.add(read)
            metric = metric_lookup.get_metric(MetricReference(element_name=metric_name))
            in_group_by_metric = kind == _IN_GROUP_BY_METRIC
            if in_group_by_metric:
                for group_by_metric_name in group_by_metrics_in_filters(metric):
                    walk(group_by_metric_name, None, None, _IN_GROUP_BY_METRIC)
            if metric.type in (MetricType.DERIVED, MetricType.RATIO):
                for input_metric in metric.input_metrics:
                    walk(input_metric.name, metric_name, scope, kind)
            elif metric.type is MetricType.CUMULATIVE:
                cumulative_type_params = metric.type_params.cumulative_type_params
                if cumulative_type_params is not None and cumulative_type_params.metric is not None:
                    walk(
                        cumulative_type_params.metric.name,
                        metric_name,
                        scope,
                        kind if in_group_by_metric else _CUMULATIVE_OR_CONVERSION_INPUT,
                    )
            elif metric.type is MetricType.CONVERSION:
                conversion_type_params = metric.type_params.conversion_type_params
                if conversion_type_params is not None:
                    if conversion_type_params.base_metric is not None:
                        walk(
                            conversion_type_params.base_metric.name,
                            metric_name,
                            scope,
                            kind if in_group_by_metric else _CUMULATIVE_OR_CONVERSION_INPUT,
                        )
                    if conversion_type_params.conversion_metric is not None:
                        walk(
                            conversion_type_params.conversion_metric.name,
                            metric_name,
                            scope,
                            kind if in_group_by_metric else _CONVERSION_METRIC_INPUT,
                        )

        for metric_spec in self._resolve_metric_result.metric_specs:
            walk(metric_spec.element_name, None, metric_spec.alias or metric_spec.element_name, _PLANNED)
        for group_by_metric_name in self._group_by_metric_names:
            walk(group_by_metric_name, None, None, _IN_GROUP_BY_METRIC)
        return frozenset(reads)

    @staticmethod
    def _reason_unread(metric_read_filter: MetricReadFilter, reads: FrozenSet[_Read]) -> Optional[str]:
        """Why the entry would filter no read, or a read it cannot apply to, naming it and its metric; None if not."""
        entry = _describe(metric_read_filter)
        metric_name = metric_read_filter.metric
        if metric_read_filter.own:
            matched = [read for read in reads if read.metric == metric_name]
        else:
            matched = [
                read
                for read in reads
                if read.metric == metric_name
                and (metric_read_filter.parent is None or metric_read_filter.parent == read.parent)
                and (metric_read_filter.scope is None or metric_read_filter.scope == read.scope)
            ]
        if len(matched) == 0:
            return f"{entry} reaches no read: the request never reads metric {metric_name!r} as the entry names it"
        in_group_by_metric = [read for read in matched if read.kind == _IN_GROUP_BY_METRIC]
        if len(in_group_by_metric) > 0:
            return (
                f"{entry} reaches metric {metric_name!r} read as, or inside, a group-by metric, whose subquery"
                " takes no filter entry"
            )
        if metric_read_filter.own:
            conversion_inputs = [read for read in matched if read.kind == _CONVERSION_METRIC_INPUT]
            if len(conversion_inputs) > 0:
                parents = sorted({read.parent for read in conversion_inputs if read.parent is not None})
                return (
                    f"{entry} reaches metric {metric_name!r} as the conversion input of {_names(parents)},"
                    " where its filter cannot be resolved"
                )
            return None
        unplanned = [read for read in matched if read.kind != _PLANNED]
        if len(unplanned) > 0:
            parents = sorted({read.parent for read in unplanned if read.parent is not None})
            return (
                f"{entry} reaches metric {metric_name!r} as an input of the cumulative or conversion metric"
                f" {_names(parents)}, where read entries do not apply"
            )
        return None


def _describe(metric_read_filter: MetricReadFilter) -> str:
    """The entry, named by its metric and what limits it."""
    if metric_read_filter.own:
        return f"the own-filter entry on metric {metric_read_filter.metric!r}"
    limits = []
    if metric_read_filter.parent is not None:
        limits.append(f"under parent {metric_read_filter.parent!r}")
    if metric_read_filter.scope is not None:
        limits.append(f"scoped to {metric_read_filter.scope!r}")
    return " ".join([f"the entry on metric {metric_read_filter.metric!r}", *limits])


def _names(names: Sequence[str]) -> str:
    return ", ".join(repr(name) for name in names)
