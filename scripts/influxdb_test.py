import os
from datetime import datetime, timezone

from influxdb_client import InfluxDBClient, Point
from influxdb_client.client.write_api import SYNCHRONOUS

with InfluxDBClient(
    url=os.environ["INFLUXDB_URL"],
    token=os.environ["INFLUXDB_TOKEN"],
    org=os.environ["INFLUXDB_ORG"]
) as client:

    write_api = client.write_api(
        write_options=SYNCHRONOUS
    )

    point = (
        Point("connection_test")
        .tag("source", "python")
        .field("test_value", 1)
        .time(datetime.now(timezone.utc))
    )

    write_api.write(
        bucket=os.environ["INFLUXDB_BUCKET"],
        record=point
    )

    print("Successfully wrote test data to InfluxDB.")
