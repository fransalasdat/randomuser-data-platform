"""Exportacion manual MongoDB -> raw JSON Lines -> stg Parquet -> PostgreSQL."""

from datetime import datetime, timedelta, timezone

from airflow.sdk import Connection, dag, task, get_current_context


@dag(
    dag_id="mongo_to_raw",
    description="MongoDB a raw, staging Parquet y PostgreSQL sin duplicar eventos.",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=30)},
    tags=["randomuser", "mongo", "rustfs", "raw", "stg", "postgres"],
)
def mongo_to_raw():
    @task(execution_timeout=timedelta(minutes=10))
    def export_mongo_to_raw():
        from randomuser_data_platform.mongo_to_raw import export_collection_to_raw
        from randomuser_data_platform.platform_connections import create_mongo_client, create_s3_client

        context = get_current_context()
        run = context["dag_run"]
        mongo = Connection.get("mongo_raw")
        s3 = Connection.get("rustfs_s3")
        mongo_extra = mongo.extra_dejson
        s3_extra = s3.extra_dejson
        client = create_mongo_client(
            host=mongo.host, port=mongo.port, username=mongo.login,
            password=mongo.password, auth_source=mongo_extra.get("authSource", "admin"),
        )
        s3_client = None
        try:
            s3_client = create_s3_client(
                endpoint_url=s3_extra["endpoint_url"], access_key=s3.login,
                secret_key=s3.password, region=s3_extra.get("region_name", "us-east-1"),
            )
            return export_collection_to_raw(
                client[mongo.schema][mongo_extra["collection"]], s3_client,
                bucket=s3_extra["bucket"], run_id=run.run_id, run_started_at=run.start_date,
            )
        finally:
            if s3_client is not None:
                s3_client.close()
            client.close()

    @task(execution_timeout=timedelta(minutes=10))
    def raw_to_stg(raw_export):
        from randomuser_data_platform.raw_to_stg import stage_raw_to_parquet
        from randomuser_data_platform.platform_connections import create_s3_client

        connection = Connection.get("rustfs_s3")
        extra = connection.extra_dejson
        client = create_s3_client(
            endpoint_url=extra["endpoint_url"], access_key=connection.login,
            secret_key=connection.password, region=extra.get("region_name", "us-east-1"),
        )
        try:
            return stage_raw_to_parquet(client, raw_export=raw_export)
        finally:
            client.close()

    @task(execution_timeout=timedelta(minutes=10))
    def stg_to_postgres(stg_export):
        import psycopg
        from randomuser_data_platform.stg_to_postgres import load_stg_to_postgres
        from randomuser_data_platform.platform_connections import create_s3_client

        postgres = Connection.get("postgres_analytics")
        storage = Connection.get("rustfs_s3")
        extra = storage.extra_dejson
        client = create_s3_client(
            endpoint_url=extra["endpoint_url"], access_key=storage.login,
            secret_key=storage.password, region=extra.get("region_name", "us-east-1"),
        )
        try:
            with psycopg.connect(
                host=postgres.host, port=postgres.port, dbname=postgres.schema,
                user=postgres.login, password=postgres.password, connect_timeout=5,
                options="-c statement_timeout=60000 -c lock_timeout=10000",
            ) as connection:
                return load_stg_to_postgres(client, connection, stg_export=stg_export)
        finally:
            client.close()

    stg_to_postgres(raw_to_stg(export_mongo_to_raw()))


mongo_to_raw()
