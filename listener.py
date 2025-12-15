"""Airflow listener to handle step cleanup on task instance completion."""
from __future__ import annotations

import logging
from dataclasses import dataclass

from airflow.listeners import hookimpl
from airflow.utils.session import create_session
from sqlalchemy import update

from task_step_plugin.models import TaskInstanceStep, StepStatus

log = logging.getLogger(__name__)


@dataclass
class TaskInstanceInfo:
    """Extracted task instance identification info."""

    dag_id: str
    run_id: str
    task_id: str
    map_index: int
    try_number: int

    @classmethod
    def from_task_instance(cls, task_instance) -> "TaskInstanceInfo | None":
        """
        Extract info from TaskInstance or RuntimeTaskInstance.

        Returns None if required attributes are missing.
        """
        dag_id = getattr(task_instance, "dag_id", None)
        run_id = getattr(task_instance, "run_id", None)
        task_id = getattr(task_instance, "task_id", None)
        map_index = getattr(task_instance, "map_index", None)
        try_number = getattr(task_instance, "try_number", None)

        if not all([dag_id, run_id, task_id]):
            log.warning(
                f"TaskStepsListener: Missing required attributes - "
                f"dag_id={dag_id}, run_id={run_id}, task_id={task_id}. "
                f"Task instance type: {type(task_instance).__name__}"
            )
            return None

        return cls(
            dag_id=dag_id,
            run_id=run_id,
            task_id=task_id,
            map_index=map_index if map_index is not None else -1,
            try_number=try_number if try_number is not None else 1,
        )


class TaskStepsListener:
    """
    Listener that marks incomplete steps when a task instance ends.

    - On success: PENDING and RUNNING steps → SKIPPED
    - On failure: PENDING → SKIPPED, RUNNING → FAILED

    Note: This listener only works in the API server context (scheduler/webserver).
    In Airflow 3.x, listeners also fire in the task worker context where direct
    database access is not allowed. The listener silently skips in that context.
    """

    @hookimpl
    def on_task_instance_failed(self, previous_state, task_instance, error):
        """Mark incomplete steps as FAILED/SKIPPED when task fails."""
        self._finalize_incomplete_steps(task_instance, task_failed=True)

    @hookimpl
    def on_task_instance_success(self, previous_state, task_instance):
        """Mark incomplete steps as SKIPPED when task succeeds."""
        self._finalize_incomplete_steps(task_instance, task_failed=False)

    def _finalize_incomplete_steps(self, task_instance, task_failed: bool):
        """
        Finalize incomplete steps when task ends.

        On success: PENDING and RUNNING steps → SKIPPED
        On failure: PENDING → SKIPPED, RUNNING → FAILED
        """
        try:
            ti = TaskInstanceInfo.from_task_instance(task_instance)
            if ti is None:
                return

            with create_session() as session:
                # PENDING steps are always marked as SKIPPED (never ran)
                result_skipped = session.execute(
                    update(TaskInstanceStep)
                    .where(
                        TaskInstanceStep.dag_id == ti.dag_id,
                        TaskInstanceStep.run_id == ti.run_id,
                        TaskInstanceStep.task_id == ti.task_id,
                        TaskInstanceStep.map_index == ti.map_index,
                        TaskInstanceStep.try_number == ti.try_number,
                        TaskInstanceStep.step_status == StepStatus.PENDING,
                    )
                    .values(step_status=StepStatus.SKIPPED)
                )
                skipped_count = result_skipped.rowcount

                # RUNNING steps: SKIPPED on success, FAILED on failure
                running_target = StepStatus.FAILED if task_failed else StepStatus.SKIPPED
                result_running = session.execute(
                    update(TaskInstanceStep)
                    .where(
                        TaskInstanceStep.dag_id == ti.dag_id,
                        TaskInstanceStep.run_id == ti.run_id,
                        TaskInstanceStep.task_id == ti.task_id,
                        TaskInstanceStep.map_index == ti.map_index,
                        TaskInstanceStep.try_number == ti.try_number,
                        TaskInstanceStep.step_status == StepStatus.RUNNING,
                    )
                    .values(step_status=running_target)
                )
                running_count = result_running.rowcount

                session.commit()

                if skipped_count > 0 or running_count > 0:
                    log.info(
                        f"TaskStepsListener: {ti.dag_id}/{ti.task_id} - "
                        f"{skipped_count} SKIPPED, {running_count} {running_target.value.upper()}"
                    )
        except RuntimeError as e:
            # In Airflow 3.x, direct database access is not allowed in task worker context
            if "Direct database access" in str(e):
                log.debug("TaskStepsListener: Skipping in task worker context (no DB access)")
            else:
                log.warning(f"TaskStepsListener: Failed to finalize steps: {e}", exc_info=True)
        except Exception as e:
            # Don't let listener errors affect task execution
            log.warning(f"TaskStepsListener: Failed to finalize steps: {e}", exc_info=True)
