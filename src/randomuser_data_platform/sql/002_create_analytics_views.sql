-- Estadisticas sobre eventos. COUNT(DISTINCT user_uuid) excluye UUID nulos.
-- Las edades se ponderan por evento, no por persona distinta.
CREATE OR REPLACE VIEW public.vw_users_by_country AS
SELECT
    country,
    COUNT(*) AS event_count,
    COUNT(DISTINCT user_uuid) AS distinct_users,
    COUNT(age) AS age_count,
    ROUND(AVG(age), 2) AS average_age,
    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY age) AS median_age,
    MIN(age) AS minimum_age,
    MAX(age) AS maximum_age,
    ROUND(100.0 * COUNT(*) / NULLIF(SUM(COUNT(*)) OVER (), 0), 2) AS pct_events
FROM public.randomuser_users
GROUP BY country;

CREATE OR REPLACE VIEW public.vw_users_by_gender AS
SELECT
    gender,
    COUNT(*) AS event_count,
    COUNT(DISTINCT user_uuid) AS distinct_users,
    COUNT(age) AS age_count,
    ROUND(AVG(age), 2) AS average_age,
    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY age) AS median_age,
    MIN(age) AS minimum_age,
    MAX(age) AS maximum_age,
    ROUND(100.0 * COUNT(*) / NULLIF(SUM(COUNT(*)) OVER (), 0), 2) AS pct_events
FROM public.randomuser_users
GROUP BY gender;

-- Un registro por columna, incluso cuando la tabla esta vacia.
-- missing_count incluye NULL y, para texto, cadenas vacias o con espacios.
CREATE OR REPLACE VIEW public.vw_data_quality AS
WITH totals AS (
    SELECT COUNT(*) AS total_events FROM public.randomuser_users
), missing AS (
    SELECT v.field_name,
           COUNT(*) FILTER (WHERE NULLIF(BTRIM(v.field_value), '') IS NULL) AS missing_count
    FROM public.randomuser_users u
    CROSS JOIN LATERAL (VALUES
        ('event_id', u.event_id),
        ('user_uuid', u.user_uuid),
        ('first_name', u.first_name),
        ('last_name', u.last_name),
        ('gender', u.gender),
        ('email', u.email),
        ('nationality', u.nationality),
        ('city', u.city),
        ('state', u.state),
        ('country', u.country),
        ('postcode', u.postcode),
        ('birth_date', u.birth_date::text),
        ('age', u.age::text),
        ('extracted_at', u.extracted_at::text),
        ('ingested_at', u.ingested_at::text),
        ('schema_hash', u.schema_hash),
        ('source_raw_key', u.source_raw_key),
        ('source_stg_key', u.source_stg_key),
        ('loaded_at', u.loaded_at::text)
    ) AS v(field_name, field_value)
    GROUP BY v.field_name
), fields AS (
    SELECT field_name FROM (VALUES
        ('event_id'), ('user_uuid'), ('first_name'), ('last_name'), ('gender'),
        ('email'), ('nationality'), ('city'), ('state'), ('country'),
        ('postcode'), ('birth_date'), ('age'), ('extracted_at'), ('ingested_at'),
        ('schema_hash'), ('source_raw_key'), ('source_stg_key'), ('loaded_at')
    ) AS f(field_name)
)
SELECT f.field_name, t.total_events,
       COALESCE(m.missing_count, 0) AS missing_count,
       t.total_events - COALESCE(m.missing_count, 0) AS populated_count,
       ROUND(100.0 * COALESCE(m.missing_count, 0) / NULLIF(t.total_events, 0), 2) AS pct_missing
FROM fields f CROSS JOIN totals t
LEFT JOIN missing m ON m.field_name = f.field_name;

-- Fecha de ingreso original en MongoDB, no fecha de carga del Parquet a SQL.
-- Un grupo con fecha NULL hace visibles eventos sin ingested_at.
CREATE OR REPLACE VIEW public.vw_daily_ingestion AS
SELECT
    (ingested_at AT TIME ZONE 'UTC')::date AS ingestion_date_utc,
    COUNT(*) AS event_count,
    COUNT(DISTINCT user_uuid) AS distinct_users,
    MIN(ingested_at) AS first_ingested_at,
    MAX(ingested_at) AS last_ingested_at
FROM public.randomuser_users
GROUP BY (ingested_at AT TIME ZONE 'UTC')::date;
