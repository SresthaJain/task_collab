import pandas as pd
from sqlalchemy import text
from database import source_engine, target_engine

with target_engine.begin() as conn:
    conn.execute(text('CREATE SCHEMA IF NOT EXISTS bronze'))

tables = [
    "Charts",
    "Priorities",
    "TaskActivities",
    "Users",
    "Worklists",
    "Milestones",
    "LogHours",
    "Processes"
]

for table in tables:

    df = pd.read_sql(f'SELECT * FROM "{table}"', source_engine)

    # Store into Bronze schema
    df.to_sql(
        table,
        con=target_engine,
        schema="bronze",
        if_exists="replace",
        index=False
    )

    print(f"{table} loaded into bronze.")