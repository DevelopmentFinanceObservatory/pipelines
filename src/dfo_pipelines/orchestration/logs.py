"""Library log messages in the Dagster run log"""

import logging
from pathlib import Path

import dagster as dg

# Loggers of Dagster and of the library that sets up its run database.
_DAGSTER_LOGGERS = ("dagster", "alembic")
_DAGSTER_PACKAGE = Path(dg.__file__).parent


class _ForwardingHandler(logging.Handler):
    """Logs each record again through the Dagster logger of the same name"""

    def filter(self, record: logging.LogRecord) -> bool | logging.LogRecord:
        """Leave out what Dagster and its storage log

        Records logged through Dagster's loggers reach the root logger too, and
        forwarding them would loop. Dagster's SQLite storage also logs up to INFO,
        through alembic and the root logger, while it holds a lock that storing a
        forwarded record waits for. A handler filters a record before taking its own
        lock, so leaving one out here never waits for another thread's record.
        """
        if record.name.startswith(_DAGSTER_LOGGERS):
            return False
        if record.levelno <= logging.INFO and Path(record.pathname).is_relative_to(
            _DAGSTER_PACKAGE
        ):
            return False
        return super().filter(record)

    def emit(self, record: logging.LogRecord) -> None:
        dg.get_dagster_logger(record.name).log(
            record.levelno, record.getMessage(), exc_info=record.exc_info
        )


def forward_library_logs_to_dagster() -> None:
    """Send libraries' INFO and higher log messages to the Dagster run log

    Dagster+ Serverless ignores `python_logs`, the instance setting that captures
    other loggers, but always captures the loggers `dg.get_dagster_logger` returns.
    """
    root = logging.getLogger()
    root.setLevel(logging.INFO)
    if not any(isinstance(handler, _ForwardingHandler) for handler in root.handlers):
        root.addHandler(_ForwardingHandler())
