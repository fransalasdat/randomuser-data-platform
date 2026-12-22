"""Prueba manual de autenticacion y consulta en PostgreSQL de datos."""

from datetime import datetime, timedelta, timezone

from airflow.sdk import Connection, dag, task


@dag(
    dag_id="check_postgres_connection",
    description="Comprobar la Connection postgres_analytics con una consulta de solo lectura.",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=30)},
    tags=["infra", "postgres"],
)
def check_postgres_connection():
    @task(execution_timeout=timedelta(minutes=1))
    def check_connection():
        import logging
        import psycopg

        settings = Connection.get("postgres_analytics")
        with psycopg.connect(
            host=settings.host, port=settings.port, dbname=settings.schema,
            user=settings.login, password=settings.password, connect_timeout=5,
            options="-c default_transaction_read_only=on -c statement_timeout=10000",
        ) as connection:
            with connection.cursor() as cursor:
                cursor.execute("SELECT current_database(), current_user, 1")
                database, user, value = cursor.fetchone()
        if value != 1:
            raise RuntimeError("PostgreSQL no devolvio el resultado esperado.")
        summary = {"status": "ok", "database": database, "user": user}
        logging.getLogger(__name__).info("Conexion PostgreSQL correcta: %s", summary)
        return summary

    check_connection()


check_postgres_connection()
