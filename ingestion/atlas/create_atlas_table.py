
import sys
from pathlib import Path

# Add the project root to Python's import path
PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))

from config.db_config import get_connection

CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS atlas_ping_results (
    id BIGSERIAL PRIMARY KEY,
    measurement_id BIGINT NOT NULL,
    probe_id BIGINT NOT NULL,
    timestamp BIGINT NOT NULL,
    destination_name TEXT,
    destination_ip TEXT,
    source_ip TEXT,
    source_address TEXT,
    protocol TEXT,
    address_family INTEGER,
    ttl INTEGER,
    packet_size INTEGER,
    packets_sent INTEGER,
    packets_received INTEGER,
    duplicate_packets INTEGER,
    min_rtt DOUBLE PRECISION,
    max_rtt DOUBLE PRECISION,
    avg_rtt DOUBLE PRECISION,
    result_details JSONB,
    measurement_type TEXT,
    measurement_name TEXT,
    measurement_interval INTEGER,
    stored_timestamp BIGINT,
    ingested_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT unique_atlas_ping
        UNIQUE (measurement_id, probe_id, timestamp)
);
"""

def create_table():
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(CREATE_TABLE_SQL)

    print("ATLAS TABLE CREATED SUCCESSFULLY")


if __name__ == "__main__":
    create_table()
