-- Enable TimescaleDB extension
CREATE EXTENSION IF NOT EXISTS timescaledb;

-- Create table for raw sensor data
CREATE TABLE IF NOT EXISTS sensor_data (
    time        TIMESTAMPTZ       NOT NULL,
    device_id   TEXT              NOT NULL,
    data_type   TEXT              NOT NULL, -- e.g., 'temperature', 'humidity', 'voltage'
    value       DOUBLE PRECISION  NOT NULL,
    metadata    JSONB             -- Extra info (e.g., battery level, signal strength)
);

-- Convert to hypertable
SELECT create_hypertable('sensor_data', 'time', if_not_exists => TRUE);

-- Create index on device_id for faster queries
CREATE INDEX IF NOT EXISTS idx_sensor_data_device_id ON sensor_data (device_id, time DESC);

-- Create a materialized view for hourly aggregates (Example of TimescaleDB power)
CREATE MATERIALIZED VIEW IF NOT EXISTS sensor_data_hourly
WITH (timescaledb.continuous) AS
SELECT time_bucket('1 hour', time) AS bucket,
       device_id,
       data_type,
       AVG(value) AS avg_value,
       MAX(value) AS max_value,
       MIN(value) AS min_value
FROM sensor_data
GROUP BY bucket, device_id, data_type;
