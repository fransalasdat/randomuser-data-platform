"""DAG manual para probar las Connections mongo_raw y rustfs_s3."""

from datetime import datetime, timedelta, timezone

from airflow.sdk import Connection, dag, task


@dag(
    dag_id="check_platform_connections",
    description="Autenticacion y lectura MongoDB; escritura y lectura S3 en RustFS.",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=30)},
    tags=["infra", "mongo", "rustfs"],
)
def check_platform_connections():
    @task(execution_timeout=timedelta(minutes=2))
    def check_mongo_connection():
        from randomuser_data_platform.platform_connections import create_mongo_client, check_mongo

        connection = Connection.get("mongo_raw")
        extra = connection.extra_dejson
        client = create_mongo_client(
            host=connection.host, port=connection.port,
            username=connection.login, password=connection.password,
            auth_source=extra.get("authSource", "admin"),
        )
        try:
            return check_mongo(client, database=connection.schema, collection=extra["collection"])
        finally:
            client.close()

    @task(execution_timeout=timedelta(minutes=2))
    def check_rustfs_connection():
        from randomuser_data_platform.platform_connections import create_s3_client, check_s3

        connection = Connection.get("rustfs_s3")
        extra = connection.extra_dejson
        region = extra.get("region_name", "us-east-1")
        client = create_s3_client(
            endpoint_url=extra["endpoint_url"], access_key=connection.login,
            secret_key=connection.password, region=region,
        )
        try:
            return check_s3(client, bucket=extra["bucket"], ensure_bucket=True, region=region)
        finally:
            client.close()

    check_mongo_connection()
    check_rustfs_connection()


check_platform_connections()
