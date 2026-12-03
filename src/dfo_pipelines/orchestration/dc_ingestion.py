from collections.abc import Sequence

import dagster as dg
from upath import UPath

from dfo_pipelines.data_commons.ingestion import ingest_bundle
from dfo_pipelines.orchestration.automation import eager_on_update_of
from dfo_pipelines.resources.knowledge_graph import KnowledgeGraphResource

# Every ingestion takes this pool, whose limit of one slot is set on the Dagster
# instance: an ingestion rewrites the shared graph, so they run one at a time.
DC_INGESTION_POOL = "dc_ingestion"


def build_dc_ingestion_asset(
    *,
    import_name: str,
    group: str,
    title: str,
    deps: Sequence[dg.AssetsDefinition] = (),
) -> dg.AssetsDefinition:
    """The `<import_name>_dc_ingestion` asset ingesting its export's bundle

    It runs after each materialization of the export, so an export that fails or
    is stopped by a blocking check ingests nothing. An update to one of `deps`
    requests no ingestion of its own.
    """
    export = dg.AssetKey(f"{import_name}_dc_export")

    @dg.asset(
        name=f"{import_name}_dc_ingestion",
        description=f"{title} bundle ingested into the Data Commons knowledge graph",
        ins={"bundle": dg.AssetIn(export)},
        group_name=group,
        kinds={"gcs"},
        deps=deps,
        automation_condition=eager_on_update_of(export),
        pool=DC_INGESTION_POOL,
    )
    def dc_ingestion(
        context: dg.AssetExecutionContext,
        knowledge_graph: KnowledgeGraphResource,
        bundle: str,
    ) -> dg.MaterializeResult:
        destination = ingest_bundle(
            UPath(bundle),
            import_name=import_name,
            settings=knowledge_graph.settings,
            log=context.log,
        )
        return dg.MaterializeResult(
            metadata={
                "dagster/uri": dg.MetadataValue.text(destination),
                "import_name": dg.MetadataValue.text(import_name),
            },
        )

    return dc_ingestion
