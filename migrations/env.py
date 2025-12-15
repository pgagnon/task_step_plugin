"""Alembic environment configuration for Task Instance Steps plugin.

NOTE: This file should only be executed by Alembic, not imported directly.
When imported by Airflow's plugin scanner, the alembic context won't be
established and the bottom section will be skipped.
"""
from __future__ import annotations

from alembic import context

from task_step_plugin.models import TaskInstanceStep, PLUGIN_SCHEMA

# Target metadata - only include task_instance_step table
target_metadata = TaskInstanceStep.metadata

# Version table name (must match alembic.ini)
VERSION_TABLE = "alembic_version_task_instance_steps"


def include_object(obj, name, type_, reflected, compare_to):
    """Only include task_instance_step table in plugin_task_steps schema."""
    if type_ == "table" and name != "task_instance_step":
        return False
    return True


def run_migrations_offline():
    """
    Run migrations in 'offline' mode.

    Generates SQL scripts without connecting to the database.
    """
    config = context.config
    url = config.get_main_option("sqlalchemy.url")
    context.configure(
        url=url,
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
        include_object=include_object,
        version_table=VERSION_TABLE,
        version_table_schema=PLUGIN_SCHEMA,
    )

    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online():
    """
    Run migrations in 'online' mode.

    Connects to the database and applies migrations.
    """
    config = context.config

    # Use connection passed via config.attributes (from run_migrations())
    connection = config.attributes.get("connection", None)

    if connection is None:
        raise RuntimeError(
            "No connection provided. This env.py expects a connection "
            "to be passed via config.attributes['connection']."
        )

    context.configure(
        connection=connection,
        target_metadata=target_metadata,
        include_object=include_object,
        render_as_batch=True,
        version_table=VERSION_TABLE,
        version_table_schema=PLUGIN_SCHEMA,
    )

    with context.begin_transaction():
        context.run_migrations()


# Only run if executed by Alembic (not when imported as a module)
try:
    if context.is_offline_mode():
        run_migrations_offline()
    else:
        run_migrations_online()
except (AttributeError, NameError):
    # Module imported outside of Alembic context - skip execution
    pass
