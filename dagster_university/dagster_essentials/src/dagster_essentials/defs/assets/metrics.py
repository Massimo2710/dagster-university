import dagster as dg
import matplotlib.pyplot as plt
import geopandas as gpd
import duckdb
import os

from dagster_essentials.defs.assets import constants

@dg.asset(
    deps=["taxi_trips", "taxi_zones"]
)
def manhattan_stats() -> None:
    query = """
        select
            zones.zone,
            zones.borough,
            zones.geometry,
            count(1) as num_trips,
        from trips
        left join zones on trips.pickup_zone_id = zones.zone_id
        where borough = 'Manhattan' and geometry is not null
        group by zone, borough, geometry
    """

    conn = duckdb.connect(os.getenv("DUCKDB_DATABASE"))
    trips_by_zone = conn.execute(query).fetch_df()

    trips_by_zone["geometry"] = gpd.GeoSeries.from_wkt(trips_by_zone["geometry"])
    trips_by_zone = gpd.GeoDataFrame(trips_by_zone)

    with open(constants.MANHATTAN_STATS_FILE_PATH, 'w') as output_file:
        output_file.write(trips_by_zone.to_json())


@dg.asset(
    deps=["manhattan_stats"],
)
def manhattan_map() -> None:
    trips_by_zone = gpd.read_file(constants.MANHATTAN_STATS_FILE_PATH)

    fig, ax = plt.subplots(figsize=(10, 10))
    trips_by_zone.plot(column="num_trips", cmap="plasma", legend=True, ax=ax, edgecolor="black")
    ax.set_title("Number of Trips per Taxi Zone in Manhattan")

    ax.set_xlim([-74.05, -73.90])  # Adjust longitude range
    ax.set_ylim([40.70, 40.82])  # Adjust latitude range
    
    # Save the image
    plt.savefig(constants.MANHATTAN_MAP_FILE_PATH, format="png", bbox_inches="tight")
    plt.close(fig)

@dg.asset(
    deps=["taxi_trips"]
)
def trips_by_week() -> None:
    query = """
        SELECT
    -- Obtenir le dimanche de la semaine (début de semaine)
    DATE_TRUNC('week', pickup_datetime) as period,
    
    -- Calculer la date de fin de semaine (samedi)
    DATE_TRUNC('week', pickup_datetime) + INTERVAL '6 days' as week_end,
    
    -- Nombre de courses dans la semaine
    COUNT(*) as total_trips,
    
    -- Somme des kilomètres parcourus
    SUM(trip_distance) as trip_distance,
    
    -- Montant total encaissé
    SUM(total_amount) as total_amount,
    
    -- Nombre de passagers total
    SUM(passenger_count) as passenger_count,

FROM trips

-- Filtrer les données valides (optionnel)
WHERE 
    pickup_datetime IS NOT NULL 
    AND dropoff_datetime IS NOT NULL
    AND trip_distance > 0
    AND total_amount > 0

GROUP BY 
    DATE_TRUNC('week', pickup_datetime)

ORDER BY 
    period ASC;
    """

    conn = duckdb.connect(os.getenv("DUCKDB_DATABASE"))
    trips_by_week = conn.execute(query).fetch_df()

    with open(constants.TRIPS_BY_WEEK_FILE_PATH, 'w') as output_file:
        output_file.write(trips_by_week.to_csv())
