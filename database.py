import os
from dotenv import load_dotenv
from sqlalchemy import create_engine

load_dotenv()

source_db = {
    "host": os.getenv("DB_HOST"),
    "user": os.getenv("DB_USER"),
    "password": os.getenv("DB_PASSWORD"),
    "dbname": os.getenv("DB_NAME"),
    "port": os.getenv("DB_PORT")
}

source_engine = create_engine(
    f"postgresql://{source_db['user']}:{source_db['password']}@"
    f"{source_db['host']}:{source_db['port']}/{source_db['dbname']}"
)

target_engine = create_engine(
    "postgresql://postgres:1289@localhost:5432/task_colab_final"
)

print("Source and Target databases connected.")