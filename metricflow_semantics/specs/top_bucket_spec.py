"""FORK: this module is the CommerceBuilds fork's own (CommerceBuilds/metricflow), not upstream's.

A request's top N: rank level A's members by one metric over the request's filtered rows, then group every fact row
by a bucket, the member when it ranks in the top N and Other otherwise. Other is aggregated from its own rows, so a
distinct count, a ratio or a last-year twin over it is exact, never a difference of two results.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import TYPE_CHECKING, Tuple

from metricflow_semantics.specs.dimension_spec import DimensionSpec
from metricflow_semantics.specs.entity_spec import EntitySpec
from metricflow_semantics.specs.group_by_metric_spec import GroupByMetricSpec
from metricflow_semantics.specs.metric_spec import MetricSpec

from metricflow_semantic_interfaces.references import EntityReference

if TYPE_CHECKING:
    from metricflow_semantics.specs.query_spec import MetricFlowQuerySpec

logger = logging.getLogger(__name__)

# The element name of the flag that marks Other's row. It is a dimension linked to A's entity, so it renders as
# `<A>__top_n_other`, a name no semantic model declares (an entity's dimension is named `<entity>__<dimension>`, and
# this one is the fork's alone).
TOP_N_OTHER_ELEMENT_NAME = "top_n_other"


@dataclass(frozen=True)
class TopBucketParameter:
    """A request's top N, as the caller names it.

    Attributes:
        metric: The metric that ranks level A's members (M), by its name.
        entity: Level A, by the name of its entity, which every metric's fact carries as its own.
        n: How many members rank.
        ranking_where: Filters only the ranking reads, beside the request's own (e.g. one that leaves a neutral
            member out of the ranking). Where-filter strings, as `where_constraints` are.
        emit_other: Whether Other's row is kept. When not, its rows are still bucketed, and the row is dropped.
    """

    metric: str
    entity: str
    n: int
    ranking_where: Tuple[str, ...] = ()
    emit_other: bool = True


@dataclass(frozen=True)
class TopBucketSpec:
    """A request's top N, resolved by the query parser.

    Attributes:
        ranking_query_spec: The ranking's own query: M grouped by A, under the request's where-filters, its time
            constraint and `ranking_where`.
        metric_spec: M.
        entity_spec: A, as the request groups by it.
        n: How many members rank.
        emit_other: @see `TopBucketParameter.emit_other`.
    """

    ranking_query_spec: MetricFlowQuerySpec
    metric_spec: MetricSpec
    entity_spec: EntitySpec
    n: int
    emit_other: bool

    @property
    def entity_reference(self) -> EntityReference:
        """A's entity, which the ranking joins on."""
        return EntityReference(self.entity_spec.element_name)

    @property
    def rank_spec(self) -> GroupByMetricSpec:
        """The ranking's M on a joined row: non-NULL exactly when the row's member ranks with a value.

        The ranking emits M as a group-by metric keyed by A (`metric_subquery_entity_links`), and the join prefixes it
        with A's entity, so it renders as `<A>__<M>`.
        """
        return GroupByMetricSpec(
            element_name=self.metric_spec.element_name,
            entity_links=(self.entity_reference,),
            metric_subquery_entity_links=(self.entity_reference,),
        )

    @property
    def other_flag_spec(self) -> DimensionSpec:
        """The flag that marks Other's row: TRUE on Other's, FALSE on every member's."""
        return DimensionSpec(element_name=TOP_N_OTHER_ELEMENT_NAME, entity_links=(self.entity_reference,))
