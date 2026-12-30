import os

import psycopg


def connect(role="generator"):
    return psycopg.connect(
        host="postgres-source",
        dbname=os.environ["SOURCE_DB"],
        user=role,
        password=os.environ[role.upper() + "_PASSWORD"],
        connect_timeout=5,
    )
