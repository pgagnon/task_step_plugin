"""Helper for tasks to report step progress.

Setup:
    Before using, create an Airflow Variable with the shared secret:

        airflow variables set task_steps_api_secret "$(python -c 'import secrets; print(secrets.token_urlsafe(32))')"

    This secret must match the one configured in the plugin.

Usage:
    from task_step_plugin.task_helper import Step

    @task
    def my_task():
        # One-liner: create step and run it
        with Step("Data Extraction").run() as s:
            s.update(source="s3://bucket")
            # ... do work ...
            s.update(records=1500)
        # Automatically marked done on exit, or failed on exception

        # Or create step first (starts in PENDING state), then run it later
        s = Step("Data Processing")
        # ... do some setup ...
        with s.run():
            process_data()
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
from contextlib import contextmanager
from typing import Any

import aiohttp

from airflow.exceptions import AirflowException
from airflow.sdk import get_current_context, Variable
from airflow.sdk.exceptions import TaskDeferred

log = logging.getLogger(__name__)

# API base URL - defaults to 127.0.0.1:8080, can be overridden via env var
API_BASE_URL = os.environ.get("AIRFLOW_API_URL", "http://127.0.0.1:8080")

# Variable name for the shared secret (must match plugin.py)
STEPS_API_SECRET_VAR = "task_steps_api_secret"

# Cache for the secret (avoid repeated Variable lookups during task execution)
_cached_secret: str | None = None


def _get_task_secret() -> str | None:
    """
    Get the shared secret from Airflow Variable.

    Returns None if the variable is not set (for backwards compatibility during migration).
    The secret is cached for the lifetime of the task execution.
    """
    global _cached_secret
    if _cached_secret is None:
        try:
            _cached_secret = Variable.get(STEPS_API_SECRET_VAR, default=None)
            if _cached_secret is None:
                log.warning(
                    f"Airflow Variable '{STEPS_API_SECRET_VAR}' not set. "
                    "Step API calls will fail. Set it with: "
                    f"airflow variables set {STEPS_API_SECRET_VAR} <secret>"
                )
        except Exception as e:
            log.warning(f"Failed to get {STEPS_API_SECRET_VAR} variable: {e}")
            return None
    return _cached_secret


async def _async_request(method: str, url: str, data: dict | None) -> tuple[int, str]:
    """Async HTTP request using aiohttp with authentication."""
    timeout = aiohttp.ClientTimeout(total=5)

    # Build headers with auth token if available
    headers: dict[str, str] = {}
    secret = _get_task_secret()
    if secret:
        headers["Authorization"] = f"Bearer {secret}"

    async with aiohttp.ClientSession(timeout=timeout, headers=headers) as session:
        kwargs = {"json": data} if data else {}
        async with session.request(method, url, **kwargs) as response:
            body = await response.text()
            return response.status, body


def _api_request(method: str, endpoint: str, data: dict | None = None) -> dict | None:
    """Make an HTTP request to the steps API using aiohttp."""
    url = f"{API_BASE_URL}/plugins/task_steps{endpoint}"
    log.debug(f"API request: {method} {url}")

    try:
        status_code, response_body = asyncio.run(_async_request(method, url, data))

        if status_code == 204:
            return None
        if status_code >= 400:
            log.error(f"API request to {url} failed: {status_code}")
            log.error(f"Response: {response_body}")
            raise Exception(f"HTTP {status_code}: {response_body}")

        return json.loads(response_body) if response_body else None
    except asyncio.TimeoutError:
        log.error(f"API request to {url} timed out")
        raise
    except Exception as e:
        log.error(f"API request to {url} failed: {e}")
        raise


class Step:
    """
    A step within an Airflow task.

    Steps are created in PENDING state and can be run using the run() context manager
    which transitions them to RUNNING and then to DONE/FAILED on exit.

    Automatically captures task context (dag_id, run_id, task_id, map_index, try_number)
    from the current Airflow task.

    Examples:
        # One-liner: create and run
        with Step("Extract Data").run() as s:
            data = extract()
            s.update(records=len(data))
            if len(data) == 0:
                s.warn()  # Step will complete with warning status

        # Separate creation and running
        s = Step("Process Data")  # Created in PENDING state
        # ... do some setup ...
        with s.run() as s:
            process_data()

    Deferrable operators:
        Steps are automatically marked as 'deferred' when TaskDeferred is raised.
        Create a new Step with the same name in execute_complete() to reacquire it:

        def execute(self, context):
            with Step("Long Running").run() as s:
                s.update(started=True)
                self.defer(trigger=MyTrigger(), method_name="execute_complete")

        def execute_complete(self, context, event):
            with Step("Long Running").run() as s:  # Reacquires existing step
                s.update(result=event)
    """

    def __init__(self, name: str, metadata: dict[str, Any] | None = None):
        """
        Create a new step in PENDING state.

        Args:
            name: The step name (unique per task instance)
            metadata: Optional initial metadata dict
        """
        self._name = name
        self._initial_metadata = metadata
        self._step_id: int | None = None
        self._task_info: dict[str, Any] = {}
        self._metadata: dict[str, Any] = {}
        self._final_status = "done"
        self._in_context = False

        # Get task instance info from Airflow context
        try:
            context = get_current_context()
        except AirflowException:
            log.warning(
                f"Step('{name}'): Not running in Airflow task context. "
                "Step will not be recorded."
            )
            return

        ti = context["ti"]

        # Extract try_number from context (1-indexed, first attempt = 1)
        try_number = context.get("try_number") or getattr(ti, "try_number", 1)

        self._task_info = {
            "dag_id": ti.dag_id,
            "run_id": ti.run_id,
            "task_id": ti.task_id,
            "map_index": ti.map_index if ti.map_index is not None else -1,
            "try_number": try_number,
        }

        # Create step in PENDING state via API
        log.debug(f"Creating step '{name}' for {self._task_info} (attempt {try_number})")
        try:
            response = _api_request("POST", "/steps/upsert", {
                **self._task_info,
                "step_name": name,
                "step_status": "pending",
                "metadata": metadata or {},
            })
            self._step_id = response.get("id") if response else None
            log.debug(f"Step '{name}' created with id={self._step_id}")
        except Exception as e:
            log.warning(f"Failed to create step '{name}': {e}")

    def update(self, **kwargs: Any) -> None:
        """Update the step's metadata (merges with existing)."""
        if self._step_id is None or not kwargs:
            return

        self._metadata.update(kwargs)

        try:
            _api_request("PUT", f"/steps/{self._step_id}", {
                "metadata": kwargs
            })
        except Exception as e:
            log.warning(f"Failed to update step metadata: {e}")

    def warn(self) -> None:
        """Mark this step to complete with warning status instead of done."""
        self._final_status = "warning"

    def skip(self) -> None:
        """Mark this step as skipped (e.g., when conditionally not executed)."""
        self._update_status("skipped")

    def _update_status(self, status: str, ignore_conflict: bool = False) -> bool:
        """
        Update the step's status via API.

        Args:
            status: The new status to set
            ignore_conflict: If True, treat 409 (already finalized) as success

        Returns:
            True if status was updated, False otherwise
        """
        if self._step_id is None:
            return False

        try:
            _api_request("PUT", f"/steps/{self._step_id}", {"step_status": status})
            return True
        except Exception as e:
            if ignore_conflict and "409" in str(e):
                log.debug(f"Step '{self._name}' already finalized by listener")
                return False
            log.warning(f"Failed to mark step '{self._name}' as {status}: {e}")
            return False

    @contextmanager
    def run(self):
        """
        Context manager to run the step.

        On entry: updates status to RUNNING
        On success: updates status to DONE (or WARNING if warn() was called)
        On TaskDeferred: updates status to DEFERRED
        On exception: updates status to FAILED

        Yields:
            self - the Step instance for method chaining

        Example:
            with Step("Process").run() as s:
                s.update(progress=50)
                # ...
        """
        self._update_status("running")
        self._in_context = True

        try:
            yield self
            # Success - mark with final status (done/warning) or leave as running (None)
            if self._final_status:
                self._update_status(self._final_status, ignore_conflict=True)
        except TaskDeferred:
            # Task is deferring - mark as 'deferred' so it can be resumed
            self._update_status("deferred")
            raise
        except Exception:
            # Mark step as failed (ignore 409 - listener may have already finalized)
            self._update_status("failed", ignore_conflict=True)
            raise
        finally:
            self._in_context = False
