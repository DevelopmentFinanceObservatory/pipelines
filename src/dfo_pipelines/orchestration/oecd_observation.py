from typing import Literal

import dagster as dg

from dfo_pipelines.extraction.oecd import (
    ObservedBulkFile,
    observe_bulk_file,
    recorded_bulk_file,
)
from dfo_pipelines.orchestration.landing import latest_observation


def observe_oecd_bulk_file(
    context: dg.AssetExecutionContext,
    dataset: Literal["crs", "dac1", "dac2a", "dac2b", "multisystem"],
    *,
    flow_url: str,
    label: str,
    prefix: str = "",
) -> ObservedBulkFile:
    """The bulk file `observe_bulk_file` gives, against what the source last recorded

    Args:
        context: The context of the source asset observing the file.
        dataset: oda_reader's name for the bulk file.
        flow_url: The OECD dataflow that lists the file.
        label: The annotation label the file is listed under.
        prefix: The prefix of the file's keys in the source's observation metadata.

    Raises:
        ValueError: As `observe_bulk_file`.
    """
    observation = latest_observation(context.instance, context.asset_key)
    previous = (
        recorded_bulk_file(observation.metadata, prefix=prefix) if observation else None
    )
    return observe_bulk_file(dataset, flow_url=flow_url, label=label, previous=previous)
