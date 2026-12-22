from collections.abc import Callable, Generator
from contextlib import AbstractContextManager, contextmanager

import dagster as dg
import pytest

from dfo_pipelines.orchestration.pools import PoolLimitError, require_single_slot_pool
from tests.helpers import instance_with_pool_limit

POOL = "example_pool"


def test_require_single_slot_pool_accepts_one_slot() -> None:
    """Test a pool limited to one slot passes"""
    with instance_with_pool_limit(POOL, 1) as instance:
        require_single_slot_pool(instance, POOL)


@contextmanager
def _instance_without_pools() -> Generator[dg.DagsterInstance]:
    """An instance that records the pool's one slot, but whose steps never claim it"""
    with dg.DagsterInstance.ephemeral() as instance:
        instance.event_log_storage.set_concurrency_slots(POOL, 1)
        yield instance


@pytest.mark.parametrize(
    "build_instance",
    [
        lambda: instance_with_pool_limit(POOL, None),
        lambda: instance_with_pool_limit(POOL, 2),
        lambda: instance_with_pool_limit("another_pool", 1),
        _instance_without_pools,
    ],
    ids=["no-limit", "two-slots", "another-pools-limit", "storage-without-pools"],
)
def test_require_single_slot_pool_refuses_any_other_limit(
    build_instance: Callable[[], AbstractContextManager[dg.DagsterInstance]],
) -> None:
    """Test a pool that lets two steps run together is refused"""
    with build_instance() as instance, pytest.raises(PoolLimitError):
        require_single_slot_pool(instance, POOL)
