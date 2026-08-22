"""
db.py
-----
Helper de conexao com o PostgreSQL usando SQLAlchemy.
"""

import os
from sqlalchemy import create_engine

DB_USER = os.getenv("POSTGRES_USER", "dw_user")
DB_PASSWORD = os.getenv("POSTGRES_PASSWORD", "dw_password")
DB_HOST = os.getenv("POSTGRES_HOST", "localhost")
DB_PORT = os.getenv("POSTGRES_PORT", "5434")
DB_NAME = os.getenv("POSTGRES_DB", "realtime_inventory")


def get_engine(echo: bool = False):
    url = f"postgresql+psycopg2://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
    return create_engine(url, echo=echo, future=True)
