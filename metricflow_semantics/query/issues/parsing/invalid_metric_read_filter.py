"""The issue for a request's filter entry on a metric read that cannot apply.

This module is CommerceBuilds' own, added in the fork.

@see `metricflow_semantics/query/metric_read_filter.py` for what an entry is, and
`metricflow_semantics/query/validation_rules/metric_read_filter_rule.py` for the checks.
"""

from __future__ import annotations

from dataclasses import dataclass

from metricflow_semantics.query.group_by_item.resolution_path import MetricFlowQueryResolutionPath
from metricflow_semantics.query.issues.issues_base import (
    MetricFlowQueryIssueType,
    MetricFlowQueryResolutionIssue,
)
from metricflow_semantics.query.metric_read_filter import MetricReadFilter
from metricflow_semantics.query.resolver_inputs.base_resolver_inputs import MetricFlowQueryResolverInput
from typing_extensions import override


@dataclass(frozen=True)
class InvalidMetricReadFilterIssue(MetricFlowQueryResolutionIssue):
    """A filter entry on a metric read that names something it cannot apply to. `reason` names the metric."""

    metric_read_filter: MetricReadFilter
    reason: str

    @staticmethod
    def from_parameters(  # noqa: D102
        metric_read_filter: MetricReadFilter,
        reason: str,
        query_resolution_path: MetricFlowQueryResolutionPath,
    ) -> InvalidMetricReadFilterIssue:
        return InvalidMetricReadFilterIssue(
            issue_type=MetricFlowQueryIssueType.ERROR,
            parent_issues=(),
            query_resolution_path=query_resolution_path,
            metric_read_filter=metric_read_filter,
            reason=reason,
        )

    @override
    def ui_description(self, associated_input: MetricFlowQueryResolverInput) -> str:
        return f"Invalid filter entry on a read of metric {self.metric_read_filter.metric!r}: {self.reason}"

    @override
    def with_path_prefix(self, path_prefix: MetricFlowQueryResolutionPath) -> InvalidMetricReadFilterIssue:
        return InvalidMetricReadFilterIssue(
            issue_type=self.issue_type,
            parent_issues=tuple(issue.with_path_prefix(path_prefix) for issue in self.parent_issues),
            query_resolution_path=self.query_resolution_path.with_path_prefix(path_prefix),
            metric_read_filter=self.metric_read_filter,
            reason=self.reason,
        )
