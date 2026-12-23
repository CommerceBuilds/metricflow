# Modified by CommerceBuilds in the fork CommerceBuilds/metricflow; each change is marked `FORK:`.
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List, Mapping, Sequence, Tuple

from metricflow_semantics.dag.sequential_id import READ_ON_SOURCES_ID_START, SequentialIdGenerator
from metricflow_semantics.model.semantic_manifest_lookup import SemanticManifestLookup
from metricflow_semantics.query.query_parser import MetricFlowQueryParser
from metricflow_semantics.specs.column_assoc import ColumnAssociationResolver
from metricflow_semantics.specs.group_by_metric_spec import GroupByMetricSpec
from metricflow_semantics.specs.query_spec import MetricFlowQuerySpec
from metricflow_semantics.time.time_spine_source import TimeSpineSource

from metricflow.dataflow.dataflow_plan import DataflowPlanNode
from metricflow.dataflow.nodes.metric_time_transform import MetricTimeDimensionTransformNode
from metricflow.dataflow.nodes.read_sql_source import ReadSqlSourceNode
from metricflow.dataset.convert_semantic_model import SemanticModelToDataSetConverter
from metricflow.dataset.semantic_model_adapter import SemanticModelDataSet
from metricflow_semantic_interfaces.references import TimeDimensionReference
from metricflow_semantic_interfaces.type_enums import DimensionType, TimeGranularity
from metricflow_semantic_interfaces.validations.span_day_map import span_day_map  # FORK: for read-on nodes


@dataclass(frozen=True)
class SourceNodeSet:
    """Contains nodes / components that are used by the `DataflowPlanBuilder` as root building blocks.

    The components in this set do not need to be dynamically generated on a per-query basis for a given semantic
    manifest.
    """

    # Semantic models without simple-metric inputs are 1:1 mapped to a ReadSqlSourceNode. Semantic models containing simple-metric inputs are
    # mapped to components with a transformation node to add `metric_time` / to support multiple aggregation time
    # dimensions. Each semantic model containing simple-metric inputs with k different aggregation time dimensions is mapped to k
    # components.
    source_nodes_for_metric_queries: Tuple[DataflowPlanNode, ...]

    # Semantic models are 1:1 mapped to a ReadSqlSourceNode.
    source_nodes_for_group_by_item_queries: Tuple[DataflowPlanNode, ...]

    # Provides time spines that can be used to satisfy time spine joins.
    time_spine_read_nodes: Mapping[TimeGranularity, ReadSqlSourceNode]

    # Provides time spines that can be used to satisfy metric_time without metrics.
    time_spine_metric_time_nodes: Mapping[TimeGranularity, MetricTimeDimensionTransformNode]

    # FORK: by time dimension name, a read-on node (`MetricTimeDimensionTransformNode.read_on_date`) on it for each
    # semantic model declaring it, with a simple-metric input whose own aggregation time dimension is another. Never
    # among `all_nodes` or any join's candidates: the recipe search offers one only as the source of a simple-metric
    # input read on its dimension (`SimpleMetricInputSpec.read_on`), so a plan without such a read never sees one.
    read_on_source_nodes: Mapping[str, Tuple[MetricTimeDimensionTransformNode, ...]] = field(default_factory=dict)

    @property
    def all_nodes(self) -> Sequence[DataflowPlanNode]:  # noqa: D102
        return (
            self.source_nodes_for_metric_queries
            + self.source_nodes_for_group_by_item_queries
            + self.time_spine_metric_time_nodes_tuple
        )

    @property
    def time_spine_metric_time_nodes_tuple(self) -> Tuple[MetricTimeDimensionTransformNode, ...]:  # noqa: D102
        return tuple(self.time_spine_metric_time_nodes.values())


class SourceNodeBuilder:
    """Helps build a `SourceNodeSet` - refer to that class for more details."""

    def __init__(  # noqa: D107
        self,
        column_association_resolver: ColumnAssociationResolver,
        semantic_manifest_lookup: SemanticManifestLookup,
    ) -> None:
        self._semantic_manifest_lookup = semantic_manifest_lookup
        data_set_converter = SemanticModelToDataSetConverter(column_association_resolver, semantic_manifest_lookup)
        self.time_spine_sources = TimeSpineSource.build_standard_time_spine_sources(
            semantic_manifest_lookup.semantic_manifest
        )

        self._time_spine_read_nodes = {}
        self._time_spine_metric_time_nodes = {}
        for base_granularity, time_spine_source in self.time_spine_sources.items():
            data_set = data_set_converter.build_time_spine_source_data_set(time_spine_source)
            read_node = ReadSqlSourceNode.create(data_set)
            self._time_spine_read_nodes[base_granularity] = read_node
            self._time_spine_metric_time_nodes[base_granularity] = MetricTimeDimensionTransformNode.create(
                parent_node=read_node,
                aggregation_time_dimension_reference=TimeDimensionReference(time_spine_source.base_column),
            )

        self._query_parser = MetricFlowQueryParser(semantic_manifest_lookup)

    def create_from_data_sets(self, data_sets: Sequence[SemanticModelDataSet]) -> SourceNodeSet:
        """Creates a `SourceNodeSet` from SemanticModelDataSets."""
        group_by_item_source_nodes: List[DataflowPlanNode] = []
        source_nodes_for_metric_queries: List[DataflowPlanNode] = []
        read_nodes_for_read_on: List[Tuple[ReadSqlSourceNode, SemanticModelDataSet]] = []  # FORK: @see below.

        lookup = self._semantic_manifest_lookup.manifest_object_lookup
        model_reference_to_simple_metric_model_lookup = {
            model_lookup.semantic_model.reference: model_lookup for model_lookup in lookup.simple_metric_model_lookups
        }
        for data_set in data_sets:
            read_node = ReadSqlSourceNode.create(data_set)
            group_by_item_source_nodes.append(read_node)

            model_reference = data_set.semantic_model_reference
            simple_metric_model_lookup = model_reference_to_simple_metric_model_lookup.get(model_reference)

            if simple_metric_model_lookup is None:
                # Dimension sources may not have any simple-metric inputs -> no aggregation time dimensions.
                source_nodes_for_metric_queries.append(read_node)
            else:
                # Splits the simple metrics by distinct aggregate time dimension.
                for (
                    time_dimension_name
                ) in simple_metric_model_lookup.aggregation_time_dimension_name_to_simple_metric_inputs.keys():
                    metric_time_transform_node = MetricTimeDimensionTransformNode.create(
                        parent_node=read_node,
                        aggregation_time_dimension_reference=TimeDimensionReference(time_dimension_name),
                    )
                    source_nodes_for_metric_queries.append(metric_time_transform_node)
                read_nodes_for_read_on.append((read_node, data_set))

        return SourceNodeSet(
            time_spine_metric_time_nodes=self._time_spine_metric_time_nodes,
            time_spine_read_nodes=self._time_spine_read_nodes,
            source_nodes_for_group_by_item_queries=tuple(group_by_item_source_nodes),
            source_nodes_for_metric_queries=tuple(source_nodes_for_metric_queries),
            read_on_source_nodes=self._build_read_on_source_nodes(read_nodes_for_read_on),  # FORK
        )

    def _build_read_on_source_nodes(
        self, read_nodes: Sequence[Tuple[ReadSqlSourceNode, SemanticModelDataSet]]
    ) -> Mapping[str, Tuple[MetricTimeDimensionTransformNode, ...]]:
        """FORK: the read-on nodes, by time dimension name (@see `SourceNodeSet.read_on_source_nodes`).

        One per (semantic model with simple-metric inputs, time dimension it declares), when some input of the model
        aggregates on another time dimension. For a span model, only on a dimension that declares a day map: its read
        binds the range's own days otherwise (@see `span_day_map.py`). They are built in an id space of their own,
        after every other node, so no other node's id moves. The engine resolves their data sets at start too
        (`MetricFlowEngine.__init__`).
        """
        lookup = self._semantic_manifest_lookup.manifest_object_lookup
        model_reference_to_simple_metric_model_lookup = {
            model_lookup.semantic_model.reference: model_lookup for model_lookup in lookup.simple_metric_model_lookups
        }
        nodes_by_time_dimension: Dict[str, List[MetricTimeDimensionTransformNode]] = {}
        with SequentialIdGenerator.id_number_space(READ_ON_SOURCES_ID_START):
            for read_node, data_set in read_nodes:
                simple_metric_model_lookup = model_reference_to_simple_metric_model_lookup[
                    data_set.semantic_model_reference
                ]
                semantic_model = simple_metric_model_lookup.semantic_model
                is_span_model = any(dimension.validity_params is not None for dimension in semantic_model.dimensions)
                own_time_dimension_names = set(
                    simple_metric_model_lookup.aggregation_time_dimension_name_to_simple_metric_inputs.keys()
                )
                for dimension in semantic_model.dimensions:
                    if dimension.type is not DimensionType.TIME:
                        continue
                    if own_time_dimension_names <= {dimension.name}:
                        continue
                    # FORK: a span model is read on another time dimension only on the days its day map says (@see
                    # `span_day_map.py`); a malformed map raises here, at start, naming the model and the dimension.
                    if is_span_model and span_day_map(semantic_model, dimension.name) is None:
                        continue
                    nodes_by_time_dimension.setdefault(dimension.name, []).append(
                        MetricTimeDimensionTransformNode.create(
                            parent_node=read_node,
                            aggregation_time_dimension_reference=TimeDimensionReference(dimension.name),
                            read_on_date=True,
                        )
                    )
        return {name: tuple(nodes) for name, nodes in nodes_by_time_dimension.items()}

    def build_source_node_inputs_for_group_by_metric(
        self, group_by_metric_spec: GroupByMetricSpec
    ) -> MetricFlowQuerySpec:
        """Build source node inputs used to satisfy requested group by metrics.

        Group by metrics are essentially metric subqueries that operate as source nodes in the DataflowPlanBuilder. We
        provide the inputs here because they require an entire DataFlowPlan generation step.

        This is just a wrapper around the query parser method, stored here to limit the scope of the DataFlowPlanBuilder's
        dependency on the query parser to only source nodes.
        """
        return self._query_parser.build_query_spec_for_group_by_metric_source_node(group_by_metric_spec)
