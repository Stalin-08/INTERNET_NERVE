
import os
import psycopg
from dotenv import load_dotenv

load_dotenv()

DB_CONFIG = {
    "host": "localhost",
    "port": 5433,
    "dbname": os.getenv("POSTGRES_DB"),
    "user": os.getenv("POSTGRES_USER"),
    "password": os.getenv("POSTGRES_PASSWORD"),
}

def get_connection():
    return psycopg.connect(**DB_CONFIG)


def test_database_connection():
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT
                    current_database(),
                    current_user,
                    version();
            """)
            result = cur.fetchone()

            print("POSTGRESQL CONNECTION SUCCESSFUL")
            print("DATABASE:", result[0])
            print("USER:", result[1])
            print("VERSION:", result[2])


if __name__ == "__main__":
    test_database_connection()
