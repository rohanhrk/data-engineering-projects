base_path = "/Volumes/flight_analytics_dev/raw/landing_files"
folders = ["flights", "airports", "passengers", "bookings"]

for folder in folders:
    dbutils.fs.mkdirs(f"{base_path}/{folder}")