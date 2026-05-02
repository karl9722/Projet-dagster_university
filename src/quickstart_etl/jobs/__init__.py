from dagster import define_asset_job, AssetSelection

# on exclut le plot (optionnel)
trip_update_job = define_asset_job(
    name="trip_update_job",
    selection=AssetSelection.all() - AssetSelection.assets("trips_plot"),
)