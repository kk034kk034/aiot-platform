CREATE TABLE IF NOT EXISTS devices (
    device_id   VARCHAR(50) PRIMARY KEY,
    name        VARCHAR(100),
    type        VARCHAR(50),
    created_at  TIMESTAMPTZ DEFAULT NOW(),
    metadata    JSONB
);

CREATE TABLE IF NOT EXISTS alerts (
    alert_id    SERIAL PRIMARY KEY,
    device_id   VARCHAR(50) REFERENCES devices(device_id),
    severity    VARCHAR(20), -- 'info', 'warning', 'critical'
    message     TEXT,
    created_at  TIMESTAMPTZ DEFAULT NOW(),
    resolved    BOOLEAN DEFAULT FALSE
);

-- Insert some dummy devices
INSERT INTO devices (device_id, name, type, metadata) VALUES
('dev001', 'Factory Sensor A', 'sensor', '{"location": "Zone 1"}'),
('dev002', 'Factory Sensor B', 'sensor', '{"location": "Zone 2"}')
ON CONFLICT (device_id) DO NOTHING;
