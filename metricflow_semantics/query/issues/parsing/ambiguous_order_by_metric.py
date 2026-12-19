"""The issue for an order-by item naming a metric that a request reads under several aliases.

This module is CommerceBuilds' own, added in the fork. @see `MetricFlowQueryResolver._resolve_order_by`.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Sequence, Tuple

from metricflow_semantics.query.group_by_item.resolution_path import MetricFlowQueryResolutionPath
from metricflow_semantics.query.issues.issues_base import (
    MetricFlowQueryIssueType,
    MetricFlowQueryResolutionIssue,
)
from metricflow_semantics.query.resolver_inputs.base_resolver_inputs import MetricFlowQueryResolverInput
from typing_extensions import override


@dataclass(frozen=True)
class AmbiguousOrderByMetricIssue(MetricFlowQueryResolutionIssue):
    """An order-by item names a metric by its name alone, and the request outputs it under more than one column."""

    metric_name: str
    output_columns: Tuple[str, ...]

    @staticmethod
    def from_parameters(  # noqa: D102
        metric_name: str,
        output_columns: Sequence[str],
        query_resolution_path: MetricFlowQueryResolutionPath,
    ) -> AmbiguousOrderByMetricIssue:
        return AmbiguousOrderByMetricIssue(
            issue_type=MetricFlowQueryIssueType.ERROR,
            parent_issues=(),
            query_resolution_path=query_resolution_path,
            metric_name=metric_name,
            output_columns=tuple(output_columns),
        )

    @override
    def ui_description(self, associated_input: MetricFlowQueryResolverInput) -> str:
        return (
            f"The order-by item {self.metric_name!r} matches more than one output column: "
            f"{', '.join(repr(column) for column in self.output_columns)}. Order by one of them by its alias."
        )

    @override
    def with_path_prefix(self, path_prefix: MetricFlowQueryResolutionPath) -> AmbiguousOrderByMetricIssue:
        return AmbiguousOrderByMetricIssue(
            issue_type=self.issue_type,
            parent_issues=tuple(issue.with_path_prefix(path_prefix) for issue in self.parent_issues),
            query_resolution_path=self.query_resolution_path.with_path_prefix(path_prefix),
            metric_name=self.metric_name,
            output_columns=self.output_columns,
        )
