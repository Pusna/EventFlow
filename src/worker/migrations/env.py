"""Оточення Alembic"""

from alembic import context
from sqlalchemy import create_engine

from src.common.config import Settings
from src.worker.repositories.rds import Base, get_database_url

engine = create_engine(get_database_url(Settings()))
with engine.connect() as connection:
    context.configure(connection=connection, target_metadata=Base.metadata)
    with context.begin_transaction():
        context.run_migrations()
