from pathlib import Path
import psycopg
from psycopg.rows import dict_row
from .config import settings

def connect():
    return psycopg.connect(settings.database_url, row_factory=dict_row)

def init_db():
    schema = Path(__file__).with_name("schema.sql").read_text()
    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute(schema)
        conn.commit()

def money(value):
    return f"{value:.2f}"
