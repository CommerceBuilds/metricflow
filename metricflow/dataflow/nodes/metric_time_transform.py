# Modified by CommerceBuilds in the fork CommerceBuilds/metricflow; each change is marked `FORK:`.
from __future__ import annotations

from dataclasses import dataclass
from typing import Sequence

from metricflow_semantics.dag.id_prefix import IdPrefix, StaticIdPrefix
from metricflow_semantics.dag.mf_dag import DisplayedProperty
from metricflow_semantics.toolkit.visitor import VisitorOutputT

from metricflow.dataflow.dataflow_plan import DataflowPlanNode
from metricflow.dataflow.dataflow_plan_visitor import DataflowPlanNodeVisitor
from metricflow_semantic_interfaces.references import TimeDimensionReference


@dataclass(frozen=True, eq=False)
class MetricTimeDimensionTransformNode(DataflowPlanNode):
    """A node transforms the input data set so that it contains the metric time dimension and relevant simple-metric inputs.

    The metric time dimension is used later to aggregate all simple-metric inputs in the data set.

    Input: a data set containing simple-metric inputs along with the associated aggregation time dimension.

    Output: a data set similar to the input data set, but includes the configured aggregation time dimension as the
    metric time dimension and only contains simple-metric inputs that are defined to use it.

    Attributes:
        aggregation_time_dimension_reference: The time dimension that simple-metric inputs in the input should be aggregated to.
        read_on_date: FORK: the node instead passes every simple-metric input whose own aggregation time dimension is
            another, each read on this one (`SimpleMetricInputSpec.read_on`): the source of a read on another time
            dimension of its fact (`MetricSpec.read_on`). False, as upstream.
    """

    aggregation_time_dimension_reference: TimeDimensionReference
    read_on_date: bool = False

    def __post_init__(self) -> None:  # noqa: D105
        super().__post_init__()
        assert len(self.parent_nodes) == 1

    @staticmethod
    def create(  # noqa: D102
        parent_node: DataflowPlanNode,
        aggregation_time_dimension_reference: TimeDimensionReference,
        read_on_date: bool = False,  # FORK: @see the class docstring.
    ) -> MetricTimeDimensionTransformNode:
        return MetricTimeDimensionTransformNode(
            parent_nodes=(parent_node,),
            aggregation_time_dimension_reference=aggregation_time_dimension_reference,
            read_on_date=read_on_date,
        )

    @classmethod
    def id_prefix(cls) -> IdPrefix:  # noqa: D102
        return StaticIdPrefix.DATAFLOW_NODE_SET_METRIC_AGGREGATION_TIME

    def accept(self, visitor: DataflowPlanNodeVisitor[VisitorOutputT]) -> VisitorOutputT:  # noqa: D102
        return visitor.visit_metric_time_dimension_transform_node(self)

    @property
    def description(self) -> str:  # noqa: D102
        # FORK: a read-on node says so; every other node's description is upstream's.
        if self.read_on_date:
            return f"Metric Time Dimension '{self.aggregation_time_dimension_reference.element_name}', Read On"
        return f"Metric Time Dimension '{self.aggregation_time_dimension_reference.element_name}'"

    @property
    def parent_node(self) -> DataflowPlanNode:  # noqa: D102
        return self.parent_nodes[0]

    @property
    def displayed_properties(self) -> Sequence[DisplayedProperty]:  # noqa: D102
        # FORK: shown only on a read-on node, so every other node displays as upstream's does.
        read_on_properties = (DisplayedProperty("read_on_date", True),) if self.read_on_date else ()
        return (
            tuple(super().displayed_properties)
            + (DisplayedProperty("aggregation_time_dimension", self.aggregation_time_dimension_reference.element_name),)
            + read_on_properties
        )

    def functionally_identical(self, other_node: DataflowPlanNode) -> bool:  # noqa: D102
        return (
            isinstance(other_node, self.__class__)
            and other_node.aggregation_time_dimension_reference == self.aggregation_time_dimension_reference
            # FORK: a read-on node outputs other inputs than the node on the same time dimension, never combined.
            and other_node.read_on_date == self.read_on_date
        )

    def with_new_parents(  # noqa: D102
        self, new_parent_nodes: Sequence[DataflowPlanNode]
    ) -> MetricTimeDimensionTransformNode:  # noqa: D102
        assert len(new_parent_nodes) == 1
        return MetricTimeDimensionTransformNode.create(
            parent_node=new_parent_nodes[0],
            aggregation_time_dimension_reference=self.aggregation_time_dimension_reference,
            read_on_date=self.read_on_date,  # FORK: @see the class docstring.
        )
