


CREATE DATABASE weatherdb;

\c weatherdb

CREATE TABLE IF NOT EXISTS weather (
    id SERIAL PRIMARY KEY,
    city VARCHAR(50),
    temperature FLOAT,
    humidity FLOAT,
    weather_description TEXT,
    date DATE
);
