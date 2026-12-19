# Modified by CommerceBuilds in the fork CommerceBuilds/metricflow; each change is marked `FORK:`.
from __future__ import annotations

import logging
from typing import Sequence

from metricflow_semantics.query.group_by_item.resolution_path import MetricFlowQueryResolutionPath
from metricflow_semantics.query.issues.issues_base import MetricFlowQueryResolutionIssueSet
from metricflow_semantics.query.issues.parsing.duplicate_metric import DuplicateMetricIssue
from metricflow_semantics.query.validation_rules.base_validation_rule import PostResolutionQueryValidationRule
from typing_extensions import override

from metricflow_semantic_interfaces.protocols import WhereFilterIntersection
from metricflow_semantic_interfaces.references import MetricReference

logger = logging.getLogger(__name__)


class DuplicateMetricValidationRule(PostResolutionQueryValidationRule):
    """Validates that a query does not include the same metric multiple times."""

    @override
    def validate_complex_metric_in_resolution_dag(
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
        # FORK: a request carrying filter entries on single metric reads, or read-on entries, may ask for one metric
        # under several output names (a custom metric reads its base under its own alias, the entries scoped to it; a
        # comparison reads its base on another time dimension under its own alias), so it counts (name, alias) pairs:
        # `m` twice is still a duplicate, `m` beside `m AS x` is not. A request without entries counts names, exactly
        # as upstream does. Two outputs under one column name are still refused by `UniqueOutputColumnValidationRule`.
        if self._resolver_input_for_query.reads_by_entry:
            name_alias_pairs = tuple(
                (metric_spec.element_name, metric_spec.alias)
                for metric_spec in self._resolve_metric_result.metric_specs
            )
            duplicate_names = sorted(
                {name for name, alias in name_alias_pairs if name_alias_pairs.count((name, alias)) > 1}
            )
            if len(duplicate_names) > 0:
                return MetricFlowQueryResolutionIssueSet.from_issue(
                    DuplicateMetricIssue.from_parameters(
                        query_resolution_path=resolution_path,
                        duplicate_metric_references=tuple(
                            MetricReference(element_name=name) for name in duplicate_names
                        ),
                    )
                )
            return MetricFlowQueryResolutionIssueSet.empty_instance()

        duplicate_metric_references = tuple(
            sorted(
                metric_reference
                for metric_reference in set(metrics_in_query)
                if metrics_in_query.count(metric_reference) > 1
            )
        )

        if len(duplicate_metric_references) > 0:
            return MetricFlowQueryResolutionIssueSet.from_issue(
                DuplicateMetricIssue.from_parameters(
                    query_resolution_path=resolution_path, duplicate_metric_references=duplicate_metric_references
                )
            )

        return MetricFlowQueryResolutionIssueSet.empty_instance()

    @override
    def validate_simple_metric_in_resolution_dag(
        self,
        metric_reference: MetricReference,
        resolution_path: MetricFlowQueryResolutionPath,
    ) -> MetricFlowQueryResolutionIssueSet:
        return MetricFlowQueryResolutionIssueSet.empty_instance()
