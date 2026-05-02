import requests
import pandas as pd
from dagster import asset
from . import constants
import matplotlib.pyplot as plt
from dagster_duckdb import DuckDBResource
from ..partitions import monthly_partition
from dagster import AssetExecutionContext


@asset(partitions_def=monthly_partition)
def taxi_trips_file(context: AssetExecutionContext) -> None:
    """
    Récupère les fichiers Parquet bruts des trajets en taxi.
    """
    partition_date_str = context.partition_key
    month_to_fetch = partition_date_str[:-3]  # ex: 2023-03-01 -> 2023-03

    raw_trips = requests.get(
        f"https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month_to_fetch}.parquet"
    )

    with open(constants.TAXI_TRIPS_TEMPLATE_FILE_PATH.format(month_to_fetch), "wb") as output_file:
        output_file.write(raw_trips.content)


@asset
def taxi_zones_file() -> None:
    """
    Récupère le fichier CSV des zones de taxi de New York.
    """
    raw_zones = requests.get(
        "https://community-engineering-artifacts.s3.us-west-2.amazonaws.com/dagster-university/data/taxi_zones.csv"
    )
    with open(constants.TAXI_ZONES_FILE_PATH, "wb") as output_file:
        output_file.write(raw_zones.content)


@asset(deps=[taxi_trips_file])
def taxi_trips(database: DuckDBResource) -> None:
    """
    Charge et nettoie les trajets taxi bruts dans DuckDB.
    """
    query = f"""
    CREATE OR REPLACE TABLE trips AS
    SELECT
        VendorID,
        tpep_pickup_datetime,
        tpep_dropoff_datetime,
        passenger_count,
        trip_distance,
        RatecodeID,
        store_and_fwd_flag,
        PULocationID,
        DOLocationID,
        payment_type,
        fare_amount,
        extra,
        mta_tax,
        tip_amount,
        tolls_amount,
        improvement_surcharge,
        total_amount,
        date_diff('minute', tpep_pickup_datetime, tpep_dropoff_datetime) AS trip_duration_minutes
    FROM '{constants.TAXI_TRIPS_TEMPLATE_FILE_PATH.format("2023-03")}'
    WHERE passenger_count IS NOT NULL
      AND trip_distance > 0
      AND fare_amount > 0
      AND total_amount > 0
      AND tpep_pickup_datetime >= '{constants.START_DATE}'
      AND tpep_pickup_datetime < '{constants.END_DATE}'
      AND date_diff('minute', tpep_pickup_datetime, tpep_dropoff_datetime) > 0
    """

    with database.get_connection() as conn:
        conn.execute(query)


@asset(deps=[taxi_zones_file])
def taxi_zones(database: DuckDBResource) -> None:
    """
    Charge les zones de taxi de NYC dans DuckDB.
    """
    query = f"""
    CREATE OR REPLACE TABLE zones AS
    SELECT
        LocationID AS zone_id,
        zone,
        borough,
        the_geom AS geometry
    FROM read_csv_auto('{constants.TAXI_ZONES_FILE_PATH}');
    """

    with database.get_connection() as conn:
        conn.execute(query)





