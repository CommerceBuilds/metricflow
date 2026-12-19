"""The issue for a request's read-on entry that cannot apply.

This module is CommerceBuilds' own, added in the fork.

@see `metricflow_semantics/query/metric_read_filter.py` (`MetricReadOn`) for what an entry is, and
`metricflow_semantics/query/validation_rules/metric_read_on_rule.py` for the checks.
"""

from __future__ import annotations

from dataclasses import dataclass

from metricflow_semantics.query.group_by_item.resolution_path import MetricFlowQueryResolutionPath
from metricflow_semantics.query.issues.issues_base import (
    MetricFlowQueryIssueType,
    MetricFlowQueryResolutionIssue,
)
from metricflow_semantics.query.metric_read_filter import MetricReadOn
from metricflow_semantics.query.resolver_inputs.base_resolver_inputs import MetricFlowQueryResolverInput
from typing_extensions import override


@dataclass(frozen=True)
class InvalidMetricReadOnIssue(MetricFlowQueryResolutionIssue):
    """A read-on entry that names something it cannot apply to. `reason` names the entry and the metric refused."""

    metric_read_on: MetricReadOn
    reason: str

    @staticmethod
    def from_parameters(  # noqa: D102
        metric_read_on: MetricReadOn,
        reason: str,
        query_resolution_path: MetricFlowQueryResolutionPath,
    ) -> InvalidMetricReadOnIssue:
        return InvalidMetricReadOnIssue(
            issue_type=MetricFlowQueryIssueType.ERROR,
            parent_issues=(),
            query_resolution_path=query_resolution_path,
            metric_read_on=metric_read_on,
            reason=reason,
        )

    @override
    def ui_description(self, associated_input: MetricFlowQueryResolverInput) -> str:
        return f"Invalid read-on entry on time dimension {self.metric_read_on.time_dimension!r}: {self.reason}"

    @override
    def with_path_prefix(self, path_prefix: MetricFlowQueryResolutionPath) -> InvalidMetricReadOnIssue:
        return InvalidMetricReadOnIssue(
            issue_type=self.issue_type,
            parent_issues=tuple(issue.with_path_prefix(path_prefix) for issue in self.parent_issues),
            query_resolution_path=self.query_resolution_path.with_path_prefix(path_prefix),
            metric_read_on=self.metric_read_on,
            reason=self.reason,
        )
