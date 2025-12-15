"""Pydantic schemas for task steps API."""
from __future__ import annotations

from datetime import datetime
from enum import Enum
from typing import Any

from pydantic import BaseModel, Field, ConfigDict


class StepStatus(str, Enum):
    """Status values for task steps."""

    PENDING = "pending"
    RUNNING = "running"
    DEFERRED = "deferred"
    DONE = "done"
    WARNING = "warning"
    FAILED = "failed"
    SKIPPED = "skipped"


# --- Request Schemas ---


class StepCreateRequest(BaseModel):
    """Schema for creating a new step."""

    dag_id: str = Field(..., min_length=1, max_length=250)
    run_id: str = Field(..., min_length=1, max_length=250)
    task_id: str = Field(..., min_length=1, max_length=250)
    map_index: int = Field(default=-1)
    try_number: int = Field(default=1, ge=1, description="Task attempt number (1-indexed)")
    step_name: str = Field(..., min_length=1, max_length=250)
    step_status: StepStatus = Field(default=StepStatus.PENDING)
    metadata: dict[str, Any] | None = Field(default_factory=dict)


class StepUpdateRequest(BaseModel):
    """Schema for updating an existing step."""

    step_status: StepStatus | None = None
    metadata: dict[str, Any] | None = None


# --- Response Schemas ---


class StepResponse(BaseModel):
    """Schema for a single step response."""

    id: int
    dag_id: str
    run_id: str
    task_id: str
    map_index: int
    try_number: int
    step_name: str
    step_status: StepStatus
    metadata: dict[str, Any]
    created_at: datetime
    updated_at: datetime

    model_config = ConfigDict(from_attributes=True)


class StepListResponse(BaseModel):
    """Schema for listing steps."""

    steps: list[StepResponse]
    total_count: int


class TrySummary(BaseModel):
    """Summary of steps for a single try."""

    try_number: int
    steps: list[StepResponse]
    step_count: int


class StepListByTryResponse(BaseModel):
    """Schema for listing steps grouped by try."""

    tries: list[TrySummary]
    latest_try: int
    total_tries: int
    total_steps: int
