"""Create task_instance_step table in plugin_task_steps schema.

Revision ID: 0001_initial
Revises:
Create Date: 2024-12-07

This migration creates the plugin_task_steps schema and task_instance_step table
for tracking sub-task progress. Uses if_not_exists=True for compatibility.
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op

# Revision identifiers
revision = "0001_initial"
down_revision = None
branch_labels = None
depends_on = None

# Schema name for plugin tables
SCHEMA = "plugin_task_steps"


def upgrade() -> None:
    """Create schema and task_instance_step table with indexes."""
    # Create the schema if it doesn't exist
    op.execute(sa.text(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}"))

    # Create the table in the plugin schema
    op.create_table(
        "task_instance_step",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("dag_id", sa.String(250), nullable=False),
        sa.Column("run_id", sa.String(250), nullable=False),
        sa.Column("task_id", sa.String(250), nullable=False),
        sa.Column("map_index", sa.Integer(), nullable=False, server_default="-1"),
        sa.Column("try_number", sa.Integer(), nullable=False, server_default="1"),
        sa.Column("step_name", sa.String(250), nullable=False),
        sa.Column("step_status", sa.String(10), nullable=False, server_default="pending"),
        sa.Column("metadata", sa.JSON(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("id", name=op.f("task_instance_step_pkey")),
        schema=SCHEMA,
        if_not_exists=True,
    )

    # Index for efficient lookup by task instance and try
    op.create_index(
        "idx_ti_step_task_instance",
        "task_instance_step",
        ["dag_id", "run_id", "task_id", "map_index", "try_number"],
        schema=SCHEMA,
        if_not_exists=True,
    )

    # Unique constraint: each step name is unique per task instance AND try
    op.create_index(
        "idx_ti_step_unique",
        "task_instance_step",
        ["dag_id", "run_id", "task_id", "map_index", "try_number", "step_name"],
        schema=SCHEMA,
        unique=True,
        if_not_exists=True,
    )


def downgrade() -> None:
    """Drop task_instance_step table, indexes, and schema."""
    op.drop_index("idx_ti_step_unique", table_name="task_instance_step", schema=SCHEMA)
    op.drop_index("idx_ti_step_task_instance", table_name="task_instance_step", schema=SCHEMA)
    op.drop_table("task_instance_step", schema=SCHEMA)
    op.execute(sa.text(f"DROP SCHEMA IF EXISTS {SCHEMA}"))
