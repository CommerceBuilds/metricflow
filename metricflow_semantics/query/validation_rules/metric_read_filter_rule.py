"""Checks a request's filter entries on single metric reads. This module is CommerceBuilds' own, added in the fork.

An entry that could not apply as written is a resolution issue naming its metric, never a silent no-op or a
mis-render (@see `metricflow_semantics/query/metric_read_filter.py`). An entry is refused when:

* it carries no filter template;
* its metric is not in the manifest;
* it is an own entry with a parent or a scope, or on a metric that is not simple;
* its parent is not in the manifest, or is not a derived or ratio metric listing the metric as a direct input;
* its scope is not the output name (alias, else name) of a metric the request asks for.
"""

from __future__ import annotations

import logging
from typing import FrozenSet, List, Optional, Sequence

from metricflow_semantics.query.group_by_item.resolution_path import MetricFlowQueryResolutionPath
from metricflow_semantics.query.issues.issues_base import MetricFlowQueryResolutionIssueSet
from metricflow_semantics.query.issues.parsing.invalid_metric_read_filter import InvalidMetricReadFilterIssue
from metricflow_semantics.query.metric_read_filter import MetricReadFilter
from metricflow_semantics.query.validation_rules.base_validation_rule import PostResolutionQueryValidationRule
from typing_extensions import override

from metricflow_semantic_interfaces.protocols import WhereFilterIntersection
from metricflow_semantic_interfaces.references import MetricReference
from metricflow_semantic_interfaces.type_enums import MetricType

logger = logging.getLogger(__name__)


class MetricReadFilterValidationRule(PostResolutionQueryValidationRule):
    """Validates the request's filter entries on single metric reads. @see the module docstring."""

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
        issues: List[InvalidMetricReadFilterIssue] = []
        for metric_read_filter in metric_read_filters:
            reason = self._reason_refused(metric_read_filter, requested_output_names)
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
