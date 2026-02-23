CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS clean;

CREATE TABLE raw.food_ratings (
    fhrs_id         INTEGER,
    business_name   TEXT,
    business_type   TEXT,
    business_type_id INTEGER,
    address_line_1  TEXT,
    address_line_2  TEXT,
    address_line_3  TEXT,
    address_line_4  TEXT,
    postcode        TEXT,
    rating_value    TEXT,
    rating_date     TEXT,
    local_authority TEXT,
    longitude       TEXT,
    latitude        TEXT,
    loaded_at       TIMESTAMP DEFAULT NOW()
);

CREATE TABLE clean.food_ratings (
    fhrs_id         INTEGER,
    business_name   TEXT NOT NULL,
    business_type   TEXT,
    postcode        TEXT,
    rating_value    INTEGER NOT NULL,
    rating_date     DATE,
    local_authority TEXT,
    longitude       DOUBLE PRECISION,
    latitude        DOUBLE PRECISION,
    loaded_at       TIMESTAMP DEFAULT NOW()
);
