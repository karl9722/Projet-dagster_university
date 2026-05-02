from .schedules import trip_update_schedule
from .jobs import trip_update_job
from dagster import Definitions, load_assets_from_modules

from .assets import trips, metrics
from .resources import database_resource

trip_assets = load_assets_from_modules([trips])
metric_assets = load_assets_from_modules([metrics])

defs = Definitions(
    assets=[*trip_assets, *metric_assets],
    resources={
        "database": database_resource,
    },
    jobs=[trip_update_job],
    schedules=[trip_update_schedule],
)