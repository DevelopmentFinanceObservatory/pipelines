"""Library log messages in the Dagster run log"""

import logging

import dagster as dg


class _ForwardingHandler(logging.Handler):
    """Logs each record again through the Dagster logger of the same name"""

    def emit(self, record: logging.LogRecord) -> None:
        # Records logged through Dagster's loggers reach the root logger too, and
        # forwarding them would loop.
        if record.name.startswith("dagster"):
            return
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
