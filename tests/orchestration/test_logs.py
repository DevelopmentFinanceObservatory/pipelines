import logging
from collections.abc import Iterator
from pathlib import Path

import pytest
from dagster._core.storage.event_log.sqlite import sqlite_event_log

from dfo_pipelines.orchestration.logs import forward_library_logs_to_dagster


class _RecordList(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


@pytest.fixture
def dagster_records() -> Iterator[list[logging.LogRecord]]:
    """The records Dagster's loggers receive, with the root logger restored after"""
    root = logging.getLogger()
    root_handlers, root_level = list(root.handlers), root.level
    dagster_logger = logging.getLogger("dagster.builtin")
    record_list = _RecordList()
    dagster_logger.addHandler(record_list)
    yield record_list.records
    dagster_logger.removeHandler(record_list)
    root.handlers[:] = root_handlers
    root.setLevel(root_level)


def test_library_info_message_reaches_the_dagster_logger_once(
    dagster_records: list[logging.LogRecord],
) -> None:
    """Test a library's INFO message is logged once through Dagster's logger"""
    forward_library_logs_to_dagster()

    logging.getLogger("some_library").info("Fetching data")

    assert [(record.name, record.getMessage()) for record in dagster_records] == [
        ("dagster.builtin.some_library", "Fetching data")
    ]


def test_library_exception_reaches_the_dagster_logger_with_its_traceback(
    dagster_records: list[logging.LogRecord],
) -> None:
    """Test a library's logged exception keeps its exception info through Dagster's logger"""
    forward_library_logs_to_dagster()
    error = ValueError("Download failed")

    try:
        raise error
    except ValueError:
        logging.getLogger("some_library").exception("Fetching data failed")

    assert [record.exc_info[1] for record in dagster_records if record.exc_info] == [
        error
    ]


def test_messages_from_setting_up_dagsters_storage_are_not_forwarded(
    dagster_records: list[logging.LogRecord],
    caplog: pytest.LogCaptureFixture,
    tmp_path: Path,
) -> None:
    """Test what the SQLite event store logs while it holds its lock is left out of
    the run log, since storing it there would wait for the same lock"""
    forward_library_logs_to_dagster()

    with sqlite_event_log.SqliteEventLogStorage(str(tmp_path)).index_connection():
        pass

    assert caplog.records
    assert dagster_records == []


def test_message_dagster_logs_through_the_root_logger_is_not_forwarded(
    dagster_records: list[logging.LogRecord],
) -> None:
    """Test a message logged by Dagster's own code is left out whatever its logger"""
    forward_library_logs_to_dagster()
    root = logging.getLogger()

    root.handle(
        root.makeRecord(
            root.name, logging.INFO, sqlite_event_log.__file__, 1, "Retrying", (), None
        )
    )

    assert dagster_records == []
