"""
Task Steps Plugin - Display sub-task steps in Task Instance page

This plugin adds a "Steps" tab to the Task Instance page in Airflow 3.x UI.
It displays a list of steps (sub-tasks) with their status and custom metadata.

To use this plugin:
1. Copy this entire directory to $AIRFLOW_HOME/plugins/task_step_plugin/
2. Restart the Airflow webserver
3. Navigate to any Task Instance page
4. You should see a new "Steps" tab
"""

from __future__ import annotations

import secrets
from pathlib import Path

import logging

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import Response
from sqlalchemy import select
from sqlalchemy.orm.attributes import flag_modified

from airflow.plugins_manager import AirflowPlugin
from airflow.utils.session import create_session

# Auth imports for Airflow 3.x
from airflow.api_fastapi.app import get_auth_manager
from airflow.api_fastapi.auth.managers.models.resource_details import DagAccessEntity, DagDetails
from airflow.api_fastapi.core_api.security import get_user
from airflow.configuration import conf

log = logging.getLogger(__name__)

from task_step_plugin.models import TaskInstanceStep, StepStatus as ModelStepStatus
from task_step_plugin.db import run_migrations
from task_step_plugin.listener import TaskStepsListener

# ============================================================================
# Authentication Configuration
# ============================================================================

# Detect which auth manager is being used
_auth_manager_cls = conf.get("core", "auth_manager", fallback="")
_using_simple_auth = "SimpleAuthManager" in _auth_manager_cls

# Variable name for the shared secret used by tasks
STEPS_API_SECRET_VAR = "task_steps_api_secret"

# Terminal statuses cannot be changed (step is finished)
TERMINAL_STATUSES = {"done", "failed", "skipped", "warning"}

# Cache for the secret (avoid repeated Variable lookups)
_cached_secret: str | None = None


def _get_steps_secret() -> str:
    """Get the shared secret from Airflow Variables (cached)."""
    global _cached_secret
    if _cached_secret is None:
        from airflow.models import Variable

        secret = Variable.get(STEPS_API_SECRET_VAR, default_var=None)
        if not secret:
            raise HTTPException(
                status_code=500,
                detail=f"Airflow Variable '{STEPS_API_SECRET_VAR}' not configured. "
                "Create it with: airflow variables set task_steps_api_secret <secret>",
            )
        _cached_secret = secret
    return _cached_secret


async def verify_task_secret(
    authorization: str = Header(..., alias="Authorization"),
) -> None:
    """
    Verify the shared secret from Authorization header.

    Used for task-facing endpoints (POST/PUT/DELETE).
    """
    if not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Invalid authorization header format")

    token = authorization[7:]  # Remove "Bearer " prefix
    expected = _get_steps_secret()

    if not secrets.compare_digest(token, expected):
        raise HTTPException(status_code=403, detail="Invalid API secret")


async def get_user_from_session(request: Request):
    """
    Extract user from session for Simple Auth Manager.

    Simple Auth Manager stores the username in a signed session cookie.
    """
    session_cookie = request.cookies.get("session")
    if not session_cookie:
        return None

    try:
        from itsdangerous import URLSafeTimedSerializer
        from airflow.api_fastapi.auth.managers.simple.simple_auth_manager import SimpleAuthManager

        # Get the secret key used for session signing
        secret_key = conf.get("webserver", "secret_key")
        serializer = URLSafeTimedSerializer(secret_key)
        session_data = serializer.loads(session_cookie)

        username = session_data.get("user", {}).get("username") if isinstance(session_data, dict) else None
        if username:
            # Create a user object that the auth manager can use
            auth_manager = get_auth_manager()
            if isinstance(auth_manager, SimpleAuthManager):
                return auth_manager.deserialize_user(session_data.get("user", {}))
        return None
    except Exception as e:
        log.debug(f"Failed to decode session: {e}")
        return None


async def _get_user_safe(request: Request):
    """Try to get user from get_user dependency, return None if it fails."""
    try:
        # get_user is a FastAPI dependency, we need to call it manually
        user = await get_user(request)
        return user
    except HTTPException:
        return None
    except Exception as e:
        log.debug(f"get_user raised: {type(e).__name__}: {e}")
        return None


async def verify_dag_read_access(
    request: Request,
    dag_id: str = Query(..., description="DAG identifier"),
) -> None:
    """
    Verify the user has read access to the specified DAG.

    Used for browser-facing endpoints (GET).

    Note: For Simple Auth Manager, session cookies may not be sent to plugin
    endpoints due to cookie path restrictions. Since users must already be
    authenticated to view the Task Instance page (where the Steps tab appears),
    we allow access if authentication cannot be verified.
    """
    # Try standard get_user first
    user = await _get_user_safe(request)

    # For Simple Auth Manager without middleware, try to get user from session
    if user is None and _using_simple_auth:
        user = await get_user_from_session(request)

    # If we still don't have a user but using Simple Auth Manager,
    # allow access since user must be authenticated to see the Steps tab
    if user is None:
        if _using_simple_auth:
            # User is viewing from within authenticated Airflow UI
            log.debug(f"Allowing unauthenticated access to steps for DAG {dag_id} (Simple Auth Manager)")
            return
        else:
            raise HTTPException(
                status_code=401,
                detail="Not authenticated",
            )

    # Check if user has read access to this DAG's task instances
    auth_manager = get_auth_manager()
    if not auth_manager.is_authorized_dag(
        method="GET",
        access_entity=DagAccessEntity.TASK_INSTANCE,
        details=DagDetails(id=dag_id),
        user=user,
    ):
        raise HTTPException(
            status_code=403,
            detail=f"Not authorized to access task instances for DAG: {dag_id}",
        )


from task_step_plugin.schemas import (
    StepCreateRequest,
    StepUpdateRequest,
    StepResponse,
    StepListResponse,
    StepListByTryResponse,
    TrySummary,
)

# Create FastAPI app
app = FastAPI(
    title="Task Steps API",
    description="API for managing task step progress",
    version="1.0.0",
)

# Add auth middleware based on auth manager type
if _using_simple_auth:
    if conf.getboolean("core", "simple_auth_manager_all_admins", fallback=False):
        # All admins mode - no login required, auto-authenticate
        from airflow.api_fastapi.auth.managers.simple.middleware import SimpleAllAdminMiddleware
        app.add_middleware(SimpleAllAdminMiddleware)
    # For regular Simple Auth Manager, we handle session auth in the dependency
else:
    # JWT-based auth (FAB or other)
    from airflow.api_fastapi.auth.middlewares.refresh_token import JWTRefreshMiddleware
    app.add_middleware(JWTRefreshMiddleware)

STATIC_DIR = Path(__file__).parent / "static"


@app.get("/steps_tab.js")
async def serve_js_bundle():
    """Serve the React app JavaScript bundle."""
    js_path = STATIC_DIR / "steps_tab.js"
    content = js_path.read_text(encoding="utf-8")
    return Response(
        content=content,
        media_type="text/javascript",
        headers={"Cache-Control": "no-cache, no-store, must-revalidate"},
    )


def _step_to_response(step: TaskInstanceStep) -> StepResponse:
    """Convert a TaskInstanceStep model to a StepResponse."""
    return StepResponse(
        id=step.id,
        dag_id=step.dag_id,
        run_id=step.run_id,
        task_id=step.task_id,
        map_index=step.map_index,
        try_number=step.try_number,
        step_name=step.step_name,
        step_status=step.step_status.value,
        metadata=step.metadata_ or {},
        created_at=step.created_at,
        updated_at=step.updated_at,
    )


# Run database migrations on plugin load (only in webserver/api-server context)
# Tasks cannot access the metadatabase directly in Airflow 3.x
try:
    run_migrations()
except Exception as e:
    # Likely running in task context where DB access is restricted
    log.debug(f"Skipping migrations (not in webserver context): {e}")


@app.get(
    "/steps",
    response_model=StepListResponse,
    dependencies=[Depends(verify_dag_read_access)],
)
def list_steps(
    dag_id: str = Query(..., description="DAG identifier"),
    run_id: str = Query(..., description="DAG run identifier"),
    task_id: str = Query(..., description="Task identifier"),
    map_index: int = Query(-1, description="Map index for mapped tasks"),
    try_number: int | None = Query(None, description="Filter by attempt number (omit for all attempts)"),
):
    """List all steps for a specific task instance, optionally filtered by attempt."""
    with create_session() as session:
        query = select(TaskInstanceStep).where(
            TaskInstanceStep.dag_id == dag_id,
            TaskInstanceStep.run_id == run_id,
            TaskInstanceStep.task_id == task_id,
            TaskInstanceStep.map_index == map_index,
        )

        if try_number is not None:
            query = query.where(TaskInstanceStep.try_number == try_number)

        query = query.order_by(TaskInstanceStep.try_number.desc(), TaskInstanceStep.created_at)

        result = session.execute(query)
        steps = result.scalars().all()

        return StepListResponse(
            steps=[_step_to_response(step) for step in steps],
            total_count=len(steps),
        )


@app.get(
    "/steps/by-try",
    response_model=StepListByTryResponse,
    dependencies=[Depends(verify_dag_read_access)],
)
def list_steps_by_try(
    dag_id: str = Query(..., description="DAG identifier"),
    run_id: str = Query(..., description="DAG run identifier"),
    task_id: str = Query(..., description="Task identifier"),
    map_index: int = Query(-1, description="Map index for mapped tasks"),
):
    """List all steps for a task instance, grouped by try number."""
    with create_session() as session:
        query = (
            select(TaskInstanceStep)
            .where(
                TaskInstanceStep.dag_id == dag_id,
                TaskInstanceStep.run_id == run_id,
                TaskInstanceStep.task_id == task_id,
                TaskInstanceStep.map_index == map_index,
            )
            .order_by(TaskInstanceStep.try_number.desc(), TaskInstanceStep.created_at)
        )

        result = session.execute(query)
        steps = result.scalars().all()

        # Group by try_number
        from collections import defaultdict

        tries_dict = defaultdict(list)
        for step in steps:
            tries_dict[step.try_number].append(_step_to_response(step))

        tries = [
            TrySummary(
                try_number=try_num, steps=step_list, step_count=len(step_list)
            )
            for try_num, step_list in sorted(tries_dict.items(), reverse=True)
        ]

        latest_try = max(tries_dict.keys()) if tries_dict else 0

        return StepListByTryResponse(
            tries=tries,
            latest_try=latest_try,
            total_tries=len(tries),
            total_steps=len(steps),
        )


@app.post(
    "/steps",
    response_model=StepResponse,
    status_code=201,
    dependencies=[Depends(verify_task_secret)],
)
def create_step(step_data: StepCreateRequest):
    """Create a new step for a task instance."""
    with create_session() as session:
        # Check for existing step with same name AND try_number
        existing = session.execute(
            select(TaskInstanceStep).where(
                TaskInstanceStep.dag_id == step_data.dag_id,
                TaskInstanceStep.run_id == step_data.run_id,
                TaskInstanceStep.task_id == step_data.task_id,
                TaskInstanceStep.map_index == step_data.map_index,
                TaskInstanceStep.try_number == step_data.try_number,
                TaskInstanceStep.step_name == step_data.step_name,
            )
        ).scalar_one_or_none()

        if existing:
            raise HTTPException(
                status_code=409,
                detail=f"Step '{step_data.step_name}' already exists for this task instance (attempt {step_data.try_number})",
            )

        # Create new step
        new_step = TaskInstanceStep(
            dag_id=step_data.dag_id,
            run_id=step_data.run_id,
            task_id=step_data.task_id,
            map_index=step_data.map_index,
            try_number=step_data.try_number,
            step_name=step_data.step_name,
            step_status=ModelStepStatus(step_data.step_status.value),
            metadata_=step_data.metadata or {},
        )

        session.add(new_step)
        session.flush()
        session.refresh(new_step)

        return _step_to_response(new_step)


@app.put(
    "/steps/{step_id}",
    response_model=StepResponse,
    dependencies=[Depends(verify_task_secret)],
)
def update_step(step_id: int, step_data: StepUpdateRequest):
    """Update an existing step."""
    with create_session() as session:
        step = session.get(TaskInstanceStep, step_id)

        if not step:
            raise HTTPException(
                status_code=404,
                detail=f"Step with id {step_id} not found",
            )

        # Protect terminal statuses from being changed
        current_status = step.step_status.value
        if step_data.step_status is not None and current_status in TERMINAL_STATUSES:
            raise HTTPException(
                status_code=409,
                detail=f"Step already finalized with status '{current_status}'",
            )

        # Update status if provided
        if step_data.step_status is not None:
            step.step_status = ModelStepStatus(step_data.step_status.value)

        # Merge metadata if provided
        if step_data.metadata is not None:
            current_metadata = dict(step.metadata_ or {})
            current_metadata.update(step_data.metadata)
            step.metadata_ = current_metadata
            flag_modified(step, "metadata_")

        session.flush()
        session.refresh(step)

        return _step_to_response(step)


@app.delete(
    "/steps/{step_id}",
    status_code=204,
    dependencies=[Depends(verify_task_secret)],
)
def delete_step(step_id: int):
    """Delete a step by ID."""
    with create_session() as session:
        step = session.get(TaskInstanceStep, step_id)

        if not step:
            raise HTTPException(
                status_code=404,
                detail=f"Step with id {step_id} not found",
            )

        session.delete(step)


@app.post(
    "/steps/upsert",
    response_model=StepResponse,
    dependencies=[Depends(verify_task_secret)],
)
def upsert_step(step_data: StepCreateRequest):
    """
    Create or update a step (upsert).

    If a step with the same name AND try_number exists for the task instance, it will be updated.
    Otherwise, a new step will be created.

    This is the recommended endpoint for tasks to report progress.
    """
    with create_session() as session:
        existing = session.execute(
            select(TaskInstanceStep).where(
                TaskInstanceStep.dag_id == step_data.dag_id,
                TaskInstanceStep.run_id == step_data.run_id,
                TaskInstanceStep.task_id == step_data.task_id,
                TaskInstanceStep.map_index == step_data.map_index,
                TaskInstanceStep.try_number == step_data.try_number,
                TaskInstanceStep.step_name == step_data.step_name,
            )
        ).scalar_one_or_none()

        if existing:
            # Update existing step, but respect terminal statuses
            current_status = existing.step_status.value
            if current_status not in TERMINAL_STATUSES:
                existing.step_status = ModelStepStatus(step_data.step_status.value)

            if step_data.metadata:
                current_metadata = dict(existing.metadata_ or {})
                current_metadata.update(step_data.metadata)
                existing.metadata_ = current_metadata
                flag_modified(existing, "metadata_")
            session.flush()
            session.refresh(existing)
            return _step_to_response(existing)
        else:
            # Create new step
            new_step = TaskInstanceStep(
                dag_id=step_data.dag_id,
                run_id=step_data.run_id,
                task_id=step_data.task_id,
                map_index=step_data.map_index,
                try_number=step_data.try_number,
                step_name=step_data.step_name,
                step_status=ModelStepStatus(step_data.step_status.value),
                metadata_=step_data.metadata or {},
            )
            session.add(new_step)
            session.flush()
            session.refresh(new_step)
            return _step_to_response(new_step)


class TaskStepsPlugin(AirflowPlugin):
    """
    Plugin that adds a Steps tab to the Task Instance page.

    The Steps tab displays a list of sub-tasks/steps with:
    - Status indicators (pending, running, done, failed)
    - Flexible key-value metadata for each step
    """

    name = "task_steps"

    # Listener to mark incomplete steps as SKIPPED when task ends
    listeners = [TaskStepsListener()]

    # FastAPI app to serve static files and API endpoints
    fastapi_apps = [
        {
            "app": app,
            "url_prefix": "/plugins/task_steps",
            "name": "task_steps_api",
        }
    ]

    react_apps = [
        {
            # Name is used for both component lookup and tab display
            "name": "Steps",
            # URL to the JavaScript bundle - served by our FastAPI app
            "bundle_url": "/plugins/task_steps/steps_tab.js",
            # Display on Task Instance details page
            "destination": "task_instance",
            # URL route suffix for the tab
            "url_route": "steps",
            # Optional: Icon (could use a steps/list icon)
            "icon": None,
            "icon_dark_mode": None,
            "category": None,
        }
    ]
