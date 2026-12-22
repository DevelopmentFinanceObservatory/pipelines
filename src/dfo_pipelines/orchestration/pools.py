import dagster as dg


class PoolLimitError(RuntimeError):
    """The Dagster instance does not limit a pool to one slot."""


def require_single_slot_pool(instance: dg.DagsterInstance, pool: str) -> None:
    """Raise unless `instance` limits `pool` to one slot

    Dagster leaves a pool with no limit unlimited, and Dagster+ reads no limit
    from this repository, so without this check the pool's steps run in parallel
    and nothing says so.

    Raises:
        PoolLimitError: If the pool has no limit or more than one slot.
    """
    storage = instance.event_log_storage
    limit = (
        storage.get_concurrency_info(pool).limit
        if storage.supports_global_concurrency_limits
        else None
    )
    if limit != 1:
        raise PoolLimitError(
            f"The {pool!r} pool's limit is {limit}, and its steps need it to be 1. "
            "Set the pool's limit to 1 in the deployment's concurrency settings "
            "(`concurrency.pools` in dagster.yaml locally)."
        )
