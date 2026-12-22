-- Una fila por evento, no necesariamente una fila por persona.
CREATE TABLE IF NOT EXISTS public.randomuser_users (
    event_id TEXT PRIMARY KEY,
    user_uuid TEXT,
    first_name TEXT,
    last_name TEXT,
    gender TEXT,
    email TEXT,
    nationality TEXT,
    city TEXT,
    state TEXT,
    country TEXT,
    postcode TEXT,
    birth_date TIMESTAMPTZ,
    age INTEGER CHECK (age >= 0),
    extracted_at TIMESTAMPTZ,
    ingested_at TIMESTAMPTZ,
    schema_hash TEXT,
    source_raw_key TEXT NOT NULL,
    source_stg_key TEXT NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
