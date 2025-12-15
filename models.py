"""SQLAlchemy model for task steps."""
from __future__ import annotations

import enum

from sqlalchemy import Column, Index, Integer, String, Enum
from sqlalchemy.types import JSON

from airflow.models.base import Base, ID_LEN, COLLATION_ARGS
from airflow.utils.sqlalchemy import UtcDateTime
from airflow.sdk import timezone


class StepStatus(str, enum.Enum):
    """Status values for task steps."""

    PENDING = "pending"
    RUNNING = "running"
    DEFERRED = "deferred"
    DONE = "done"
    WARNING = "warning"
    FAILED = "failed"
    SKIPPED = "skipped"


# Schema name for plugin tables (isolated from Airflow's tables)
PLUGIN_SCHEMA = "plugin_task_steps"


class TaskInstanceStep(Base):
    """
    Model to track sub-task steps within a task instance.

    Each step represents a logical unit of work within a task,
    with its own status and flexible metadata.
    """

    __tablename__ = "task_instance_step"
    __table_args__: dict  # Declared below after column definitions

    # Primary key
    id = Column(Integer, primary_key=True, autoincrement=True)

    # Task instance identification (matches Airflow's TaskInstance)
    dag_id = Column(String(ID_LEN, **COLLATION_ARGS), nullable=False)
    run_id = Column(String(ID_LEN, **COLLATION_ARGS), nullable=False)
    task_id = Column(String(ID_LEN, **COLLATION_ARGS), nullable=False)
    map_index = Column(Integer, nullable=False, default=-1)
    try_number = Column(Integer, nullable=False, default=1)

    # Step information
    step_name = Column(String(250), nullable=False)
    step_status = Column(
        Enum(StepStatus),
        nullable=False,
        default=StepStatus.PENDING,
    )

    # Flexible metadata as JSON
    metadata_ = Column("metadata", JSON, nullable=True, default=dict)

    # Timestamps
    created_at = Column(UtcDateTime, default=timezone.utcnow, nullable=False)
    updated_at = Column(
        UtcDateTime, default=timezone.utcnow, onupdate=timezone.utcnow, nullable=False
    )

    __table_args__ = (
        # Index for efficient lookup by task instance and try
        Index("idx_ti_step_task_instance", dag_id, run_id, task_id, map_index, try_number),
        # Unique constraint: each step name is unique per task instance AND try
        Index(
            "idx_ti_step_unique",
            dag_id,
            run_id,
            task_id,
            map_index,
            try_number,
            step_name,
            unique=True,
        ),
        {"schema": PLUGIN_SCHEMA, "extend_existing": True},
    )

    def __repr__(self):
        return (
            f"<TaskInstanceStep {self.step_name} "
            f"({self.dag_id}/{self.task_id}@{self.run_id} try={self.try_number}) "
            f"[{self.step_status.value}]>"
        )
