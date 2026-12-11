"""FORK: this module is the CommerceBuilds fork's own (CommerceBuilds/metricflow), not upstream's.

A top N's bucket: level A's key replaced by the member when it ranks in the top N, else NULL, and a flag that marks
Other's rows. @see `TopBucketNode`.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Sequence

from metricflow_semantics.dag.id_prefix import IdPrefix, StaticIdPrefix
from metricflow_semantics.dag.mf_dag import DisplayedProperty
from metricflow_semantics.specs.dimension_spec import DimensionSpec
from metricflow_semantics.specs.entity_spec import EntitySpec
from metricflow_semantics.specs.group_by_metric_spec import GroupByMetricSpec
from metricflow_semantics.toolkit.visitor import VisitorOutputT

from metricflow.dataflow.dataflow_plan import DataflowPlanNode
from metricflow.dataflow.dataflow_plan_visitor import DataflowPlanNodeVisitor

logger = logging.getLogger(__name__)


@dataclass(frozen=True, eq=False)
class TopBucketNode(DataflowPlanNode):
    """Buckets each row's level-A key: the member when it ranks, NULL when it falls in Other.

    The parent's rows carry the ranking joined LEFT OUTER on A's entity, so a row's `rank_spec` is the ranking's M
    for its member: non-NULL exactly when the member ranks in the top N with a value. Every other column passes through
    unchanged. The output replaces A's column, under A's own column name, with
    `CASE WHEN <rank> IS NOT NULL THEN <A> END`, and adds `other_flag_spec` as `<rank> IS NULL`, so a row whose own key
    is NULL (a member that names none) is told from Other by the flag, not by the key.

    The node adds and drops no row: it is a select over its parent. It sits after the branch's where-filters, so a
    filter on A sees the row's own key.

    Attributes:
        entity_spec: A, the column bucketed.
        rank_spec: The joined ranking's M.
        other_flag_spec: The flag added, TRUE on Other's rows.
    """

    entity_spec: EntitySpec
    rank_spec: GroupByMetricSpec
    other_flag_spec: DimensionSpec

    def __post_init__(self) -> None:  # noqa: D105
        super().__post_init__()
        assert len(self.parent_nodes) == 1

    @staticmethod
    def create(  # noqa: D102
        parent_node: DataflowPlanNode,
        entity_spec: EntitySpec,
        rank_spec: GroupByMetricSpec,
        other_flag_spec: DimensionSpec,
    ) -> TopBucketNode:
        return TopBucketNode(
            parent_nodes=(parent_node,),
            entity_spec=entity_spec,
            rank_spec=rank_spec,
            other_flag_spec=other_flag_spec,
        )

    @classmethod
    def id_prefix(cls) -> IdPrefix:  # noqa: D102
        return StaticIdPrefix.DATAFLOW_NODE_TOP_BUCKET_ID_PREFIX

    def accept(self, visitor: DataflowPlanNodeVisitor[VisitorOutputT]) -> VisitorOutputT:  # noqa: D102
        return visitor.visit_top_bucket_node(self)

    @property
    def description(self) -> str:  # noqa: D102
        return "Bucket the Top N"

    @property
    def parent_node(self) -> DataflowPlanNode:  # noqa: D102
        return self.parent_nodes[0]

    @property
    def displayed_properties(self) -> Sequence[DisplayedProperty]:  # noqa: D102
        return tuple(super().displayed_properties) + (
            DisplayedProperty("entity_spec", self.entity_spec),
            DisplayedProperty("rank_spec", self.rank_spec),
            DisplayedProperty("other_flag_spec", self.other_flag_spec),
        )

    def functionally_identical(self, other_node: DataflowPlanNode) -> bool:  # noqa: D102
        return (
            isinstance(other_node, self.__class__)
            and other_node.entity_spec == self.entity_spec
            and other_node.rank_spec == self.rank_spec
            and other_node.other_flag_spec == self.other_flag_spec
        )

    def with_new_parents(self, new_parent_nodes: Sequence[DataflowPlanNode]) -> TopBucketNode:  # noqa: D102
        assert len(new_parent_nodes) == 1
        return TopBucketNode.create(
            parent_node=new_parent_nodes[0],
            entity_spec=self.entity_spec,
            rank_spec=self.rank_spec,
            other_flag_spec=self.other_flag_spec,
        )
