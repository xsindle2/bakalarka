"""Společné připojení aplikace a importních skriptů k PostgreSQL."""

import os
import psycopg2

def pripojit_databazi() -> psycopg2.extensions.connection:
    return psycopg2.connect(
        host=os.getenv("DB_HOST"),
        database=os.getenv("DB_NAME"),
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASS"),
        connect_timeout=5,
    )
