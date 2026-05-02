import pandas as pd
import matplotlib.pyplot as plt
from dagster import asset
from dagster_duckdb import DuckDBResource

from . import constants



@asset(deps=["taxi_trips", "taxi_zones"])
def manhattan_stats(database: DuckDBResource) -> pd.DataFrame:
    """
    Calcule les statistiques de trajets par zone à Manhattan.
    """
    query = """
    SELECT
        z.zone,
        z.borough,
        COUNT(*) AS num_trips
    FROM trips t
    LEFT JOIN zones z
        ON t.PULocationID = z.zone_id
    WHERE lower(z.borough) = 'manhattan'
    GROUP BY z.zone, z.borough
    ORDER BY num_trips DESC
    """

    with database.get_connection() as conn:
        df = conn.execute(query).fetch_df()

    return df


@asset(deps=["taxi_trips", "taxi_zones"])
def trips_by_week(database: DuckDBResource) -> pd.DataFrame:
    """
    Agrège les trajets Manhattan par semaine.
    """
    query = """
    SELECT
        strftime(date_trunc('week', tpep_pickup_datetime), '%Y-%m-%d') AS period,
        COUNT(*) AS num_trips,
        AVG(passenger_count) AS avg_passengers,
        AVG(trip_distance) AS avg_distance,
        AVG(trip_duration_minutes) AS avg_duration_mins,
        AVG(fare_amount) AS avg_fare,
        AVG(tip_amount) AS avg_tip,
        AVG(total_amount) AS avg_total
    FROM trips t
    LEFT JOIN zones z
        ON t.PULocationID = z.zone_id
    WHERE lower(z.borough) = 'manhattan'
    GROUP BY 1
    ORDER BY 1
    """

    with database.get_connection() as conn:
        df = conn.execute(query).fetch_df()

    df.to_csv(constants.TRIPS_BY_WEEK_FILE_PATH, index=False)
    return df


@asset
def trips_plot(trips_by_week: pd.DataFrame) -> None:
    """
    Génère un graphique du nombre de trajets par semaine.
    """
    df = trips_by_week.copy()

    plt.figure()

    plt.plot(df["period"], df["num_trips"], marker="o")

    plt.title("Nombre de trajets taxi (Manhattan) par semaine")
    plt.xlabel("Semaine")
    plt.ylabel("Nombre de trajets")

    plt.xticks(rotation=45)

    plt.tight_layout()

    plt.savefig(constants.TRIPS_BY_WEEK_FILE_PATH.replace(".csv", ".png"))

    plt.close()