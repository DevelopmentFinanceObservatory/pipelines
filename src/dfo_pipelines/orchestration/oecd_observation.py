from typing import Literal

import dagster as dg

from dfo_pipelines.extraction.oecd import (
    ObservedBulkFile,
    observe_bulk_file,
    recorded_bulk_file,
)
from dfo_pipelines.orchestration.landing import latest_observation
from dfo_pipelines.orchestration.pools import require_single_slot_pool

# Every OECD source takes this pool, whose limit of one slot is set on the Dagster
# instance: an observation is compared with the one before it, so they run one at a
# time.
OECD_OBSERVATION_POOL = "oecd_observation"

# `dg.observable_source_asset` takes no `pool`, and Dagster reads this tag as one.
OECD_OBSERVATION_OP_TAGS = {"dagster/concurrency_key": OECD_OBSERVATION_POOL}


def observe_oecd_bulk_file(
    context: dg.AssetExecutionContext,
    dataset: Literal["crs", "dac1", "dac2a", "dac2b", "multisystem"],
    *,
    prefix: str = "",
) -> ObservedBulkFile:
    """The bulk file `observe_bulk_file` gives, against what the source last recorded

    The source asset's `op_tags` are `OECD_OBSERVATION_OP_TAGS`, which hold the pool's
    slot from before the latest observation is read until the new one is stored.

    Args:
        context: The context of the source asset observing the file.
        dataset: oda_reader's name for the bulk file.
        prefix: The prefix of the file's keys in the source's observation metadata.

    Raises:
        PoolLimitError: If the instance does not limit the pool to one slot.
        ConnectionError: As `observe_bulk_file`.
        ValueError: As `observe_bulk_file`.
    """
    require_single_slot_pool(context.instance, OECD_OBSERVATION_POOL)
    observation = latest_observation(context.instance, context.asset_key)
    previous = (
        recorded_bulk_file(observation.metadata, prefix=prefix) if observation else None
    )
    return observe_bulk_file(dataset, previous=previous)
