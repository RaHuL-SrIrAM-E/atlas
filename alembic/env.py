from alembic import context
from sqlalchemy import create_engine, pool

from atlas.core.config import load_settings, normalise_database_url
from atlas.infrastructure.db.orm import Base

config = context.config
target_metadata = Base.metadata


def _url() -> str:
    # Programmatic callers (tests) may set sqlalchemy.url explicitly.
    explicit = config.get_main_option("sqlalchemy.url")
    return normalise_database_url(explicit) if explicit else load_settings().database_url


def run_migrations_offline() -> None:
    context.configure(url=_url(), target_metadata=target_metadata, literal_binds=True)
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    engine = create_engine(_url(), poolclass=pool.NullPool)
    with engine.connect() as connection:
        context.configure(connection=connection, target_metadata=target_metadata)
        with context.begin_transaction():
            context.run_migrations()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
