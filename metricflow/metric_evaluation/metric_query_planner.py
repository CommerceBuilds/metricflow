# Modified by CommerceBuilds in the fork CommerceBuilds/metricflow; each change is marked `FORK:`.
from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from collections.abc import Iterable, Sequence
from typing import Optional, Tuple

from metricflow_semantics.errors.custom_grain_not_supported import error_if_not_standard_grain
from metricflow_semantics.model.semantics.metric_lookup import MetricLookup
from metricflow_semantics.query.group_by_item.filter_spec_resolution.filter_location import WhereFilterLocation
from metricflow_semantics.query.metric_read_filter import (  # FORK: @see `_build_input_metric_specs_for_derived_metric`
    MetricReadFilter,
    MetricReadOn,
    as_where_filter_intersection,
    read_filter_templates,
    read_on_for,
    scope_applies_at_or_below,
)
from metricflow_semantics.semantic_graph.lookups.manifest_object_lookup import ManifestObjectLookup
from metricflow_semantics.specs.column_assoc import ColumnAssociationResolver
from metricflow_semantics.specs.instance_spec import LinkableInstanceSpec
from metricflow_semantics.specs.metric_spec import MetricSpec
from metricflow_semantics.specs.time_window import TimeWindow
from metricflow_semantics.specs.where_filter.where_filter_spec import WhereFilterSpec
from metricflow_semantics.specs.where_filter.where_filter_spec_factory import WhereFilterSpecFactory

from metricflow.metric_evaluation.metric_query_helper import MetricQueryHelper
from metricflow.metric_evaluation.plan.me_plan import (
    MetricEvaluationPlan,
)
from metricflow.plan_conversion.node_processor import PredicatePushdownState
from metricflow_semantic_interfaces.references import MetricReference
from metricflow_semantic_interfaces.type_enums import TimeGranularity

logger = logging.getLogger(__name__)


class MetricEvaluationPlanner(ABC):
    """ABC for a planner that creates a metric evaluation plan."""

    def __init__(  # noqa: D107
        self,
        manifest_object_lookup: ManifestObjectLookup,
        metric_lookup: MetricLookup,
        column_association_resolver: ColumnAssociationResolver,
    ) -> None:
        self._manifest_object_lookup = manifest_object_lookup
        self._column_association_resolver = column_association_resolver
        self._query_helper = MetricQueryHelper(metric_lookup)

    @abstractmethod
    def build_plan(
        self,
        metric_specs: Sequence[MetricSpec],
        group_by_item_specs: Sequence[LinkableInstanceSpec],
        predicate_pushdown_state: PredicatePushdownState,
        filter_spec_factory: WhereFilterSpecFactory,
    ) -> MetricEvaluationPlan:
        """Builds a plan for the given metrics / group-by items."""
        raise NotImplementedError

    def _build_input_metric_specs_for_derived_metric(
        self,
        metric_name: str,
        additional_filter_specs: Iterable[WhereFilterSpec],
        filter_spec_factory: WhereFilterSpecFactory,
        metric_read_filters: Sequence[MetricReadFilter] = (),
        scope: Optional[str] = None,
        metric_read_ons: Sequence[MetricReadOn] = (),
        read_on: Optional[str] = None,
    ) -> Sequence[MetricSpec]:
        """For a metric that has input metrics (e.g. derived), return the metric specs for the input.

        FORK: `metric_read_filters` are the request's filter entries on single metric reads, and `scope` the output name
        of the requested metric these inputs are read under (@see `metric_read_filter.py`). `metric_read_ons` are its
        read-on entries, and `read_on` the time dimension this metric's own read is on, which every input inherits
        (@see `MetricReadOn`). All default to none, which builds the specs exactly as upstream does.
        """
        metric = self._manifest_object_lookup.get_metric(metric_name)

        # This is the filter that's defined for the metric in the configs.
        metric_definition_filter_specs = filter_spec_factory.create_from_where_filter_intersection(
            filter_location=WhereFilterLocation.for_metric(MetricReference(element_name=metric_name)),
            filter_intersection=metric.filter,
        )

        input_metric_specs: list[MetricSpec] = []

        for input_metric in metric.input_metrics:
            where_filter_specs = list(
                filter_spec_factory.create_from_where_filter_intersection(
                    filter_location=WhereFilterLocation.for_input_metric(
                        input_metric_reference=input_metric.as_reference
                    ),
                    filter_intersection=input_metric.filter,
                )
            )
            # FORK: the request's entries on this input's read under this metric and scope, right after the input's
            # own YAML filter: where a manifest copy's input would have carried them, so the read renders the same.
            where_filter_specs.extend(
                filter_spec_factory.create_from_where_filter_intersection(
                    filter_location=WhereFilterLocation.for_input_metric(
                        input_metric_reference=input_metric.as_reference
                    ),
                    filter_intersection=as_where_filter_intersection(
                        read_filter_templates(
                            metric_read_filters,
                            metric=input_metric.name,
                            parent=metric_name,
                            scope=scope,
                            input_alias=input_metric.alias,
                        )
                    ),
                )
            )
            where_filter_specs.extend(metric_definition_filter_specs)
            where_filter_specs.extend(additional_filter_specs)

            input_metric_offset_to_grain: Optional[TimeGranularity] = None
            if input_metric.offset_to_grain is not None:
                input_metric_offset_to_grain = error_if_not_standard_grain(
                    context=f"Metric({metric.name}).InputMetric({input_metric.name}).offset_to_grain",
                    input_granularity=input_metric.offset_to_grain,
                )

            spec = MetricSpec.create(
                element_name=input_metric.name,
                where_filter_specs=where_filter_specs,
                alias=input_metric.alias,
                offset_window=(
                    TimeWindow(
                        count=input_metric.offset_window.count,
                        granularity=input_metric.offset_window.granularity,
                    )
                    if input_metric.offset_window
                    else None
                ),
                offset_to_grain=input_metric_offset_to_grain,
            )
            # FORK: an input read differently under this scope than outside it carries the scope as its identity, so it
            # is never taken for the same read outside the scope (@see `MetricSpec.scope`).
            if scope is not None and scope_applies_at_or_below(
                metric_read_filters,
                metric=input_metric.name,
                parent=metric_name,
                scope=scope,
                input_metrics=self._input_metrics,
                metric_read_ons=metric_read_ons,
                input_alias=input_metric.alias,
            ):
                spec = spec.with_scope(scope)
            # FORK: an input is read on the time dimension its parent is read on, or else on the one a read-on entry
            # names for it (@see `MetricSpec.read_on`).
            input_read_on = self.effective_read_on(
                input_metric.name,
                read_on
                or read_on_for(
                    metric_read_ons,
                    metric=input_metric.name,
                    parent=metric_name,
                    input_alias=input_metric.alias,
                    scope=scope,
                ),
            )
            if input_read_on is not None:
                spec = spec.with_read_on(input_read_on)
            input_metric_specs.append(spec)
        return input_metric_specs

    def _input_metrics(self, metric_name: str) -> Sequence[Tuple[str, Optional[str]]]:
        """FORK: a metric's direct inputs, each as (name, alias), for `scope_applies_at_or_below`."""
        metric = self._manifest_object_lookup.get_metric(metric_name)
        return tuple((input_metric.name, input_metric.alias) for input_metric in metric.input_metrics)

    def effective_read_on(self, metric_name: str, read_on: Optional[str]) -> Optional[str]:
        """FORK: the time dimension a read of `metric_name` on `read_on` carries as its identity, or None.

        None when `read_on` is None, or when every simple metric below the read aggregates on `read_on` already: such
        a read is the read it always is, and is taken for it (@see `MetricSpec.read_on`).
        """
        if read_on is None:
            return None

        def differs(name: str) -> bool:
            simple_metric_input = self._manifest_object_lookup.simple_metric_name_to_input.get(name)
            if simple_metric_input is not None:
                return simple_metric_input.agg_time_dimension_name != read_on
            metric = self._manifest_object_lookup.get_metric(name)
            return any(differs(input_metric.name) for input_metric in metric.input_metrics)

        return read_on if differs(metric_name) else None
