"""Database migration runner for Task Instance Steps plugin.

This module provides Alembic-based migrations that run automatically
when the plugin loads, similar to the previous _ensure_table() approach
but with proper version tracking and migration support.
"""
from __future__ import annotations

import logging
from pathlib import Path

from alembic import command
from alembic.config import Config

from airflow import settings

log = logging.getLogger(__name__)

PACKAGE_DIR = Path(__file__).parent
VERSION_TABLE = "alembic_version_task_instance_steps"

_migrations_run = False


def get_alembic_config() -> Config:
    """Get Alembic configuration for the plugin."""
    config = Config(str(PACKAGE_DIR / "alembic.ini"))
    config.set_main_option("script_location", (PACKAGE_DIR / "migrations").as_posix())
    config.set_main_option("sqlalchemy.url", settings.SQL_ALCHEMY_CONN.replace("%", "%%"))
    return config


def run_migrations() -> None:
    """
    Run pending database migrations.

    Safe to call multiple times - will only run once per process.
    Uses Alembic to track which migrations have been applied.
    """
    global _migrations_run
    if _migrations_run:
        return

    log.debug("Running task_instance_steps database migrations...")

    config = get_alembic_config()

    # Use connect() instead of begin() to avoid connection branching issues
    with settings.engine.connect() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "head")
        connection.commit()

    _migrations_run = True
    log.debug("Task instance steps migrations complete")
