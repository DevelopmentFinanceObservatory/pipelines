"""The sensor that evaluates every asset's automation condition"""

import os

import dagster as dg


def automation_sensor_default_status() -> dg.DefaultSensorStatus:
    """The sensor's status on a fresh instance: `AUTOMATION_SENSOR_DEFAULT_STATUS`,
    else STOPPED in a Dagster+ branch deployment and RUNNING everywhere else.

    A running sensor ingests every new export into the knowledge graph its
    environment names, so a branch deployment starts stopped and an operator
    switches it on there by choice.
    """
    branch = os.getenv("DAGSTER_CLOUD_IS_BRANCH_DEPLOYMENT") == "1"
    return dg.DefaultSensorStatus(
        os.getenv(
            "AUTOMATION_SENSOR_DEFAULT_STATUS", "STOPPED" if branch else "RUNNING"
        )
    )


automation_condition_sensor = dg.AutomationConditionSensorDefinition(
    "automation_condition_sensor",
    target=dg.AssetSelection.all(include_sources=True),
    default_status=automation_sensor_default_status(),
)
