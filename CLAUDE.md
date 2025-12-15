# Airflow 3.x React Plugin Development

## Key Learnings

### 1. Static File Serving

Airflow 3.x does **not** automatically serve static files from plugin directories. You must create a FastAPI endpoint to serve your JavaScript bundle:

```python
from fastapi import FastAPI
from fastapi.responses import Response

static_app = FastAPI()

@static_app.get("/steps_tab.js")
async def serve_js_bundle():
    js_path = STATIC_DIR / "steps_tab.js"
    content = js_path.read_text(encoding="utf-8")
    return Response(
        content=content,
        media_type="text/javascript",  # Must be text/javascript, not application/json
        headers={"Cache-Control": "no-cache"},
    )
```

**Important:** Do NOT use `/api/v1/` prefix for the FastAPI app - Airflow forces JSON content-type for API routes. Use a prefix like `/plugins/your_plugin/` instead.

### 2. Component Export Format

Airflow uses dynamic `import()` and then looks for the component on `globalThis[name]`. The JavaScript bundle must:

1. Use an **IIFE** (Immediately Invoked Function Expression) pattern
2. Assign the component to `window` and `globalThis` using the exact name from the plugin config
3. Also assign to `window.AirflowPlugin` as a fallback

```javascript
(function() {
  var React = window.React;
  var useState = React.useState;
  var useEffect = React.useEffect;

  function MyComponent(props) {
    // Component implementation using window.React
    return React.createElement("div", null, "Hello");
  }

  // CRITICAL: Assign to globals - name must match "name" in plugin.py
  window.Steps = MyComponent;
  window.AirflowPlugin = MyComponent;
  if (typeof globalThis !== 'undefined') {
    globalThis.Steps = MyComponent;
    globalThis.AirflowPlugin = MyComponent;
  }
})();

// ES module exports as fallback
var Steps = window.Steps;
export default Steps;
export { Steps };
```

**Why IIFE?** Standard ES module `export default` alone does NOT work. Airflow's bundled code looks for `globalThis[name]` after the dynamic import, and due to module scoping or timing issues, plain ES module exports are not found.

### 3. React Access

- React is available on `window.React` at render time
- Access `useState`, `useEffect`, etc. from `window.React` inside the IIFE
- Do NOT use ES module `import React from 'react'` - it won't work

### 4. Plugin Configuration

```python
class MyPlugin(AirflowPlugin):
    name = "my_plugin"

    fastapi_apps = [
        {
            "app": static_app,
            "url_prefix": "/plugins/my_plugin",  # NOT /api/v1/...
            "name": "my_plugin_static",
        }
    ]

    react_apps = [
        {
            "name": "Steps",  # Used for BOTH component lookup AND tab display
            "bundle_url": "/plugins/my_plugin/my_component.js",
            "destination": "task_instance",  # or: nav, dag, dag_run, task, dashboard
            "url_route": "steps",
            "icon": None,
            "icon_dark_mode": None,
            "category": None,
        }
    ]
```

### 5. Available Props

For `destination: "task_instance"`, your component receives:
- `dagId` - DAG identifier
- `taskId` - Task identifier
- `runId` - DAG run identifier
- `mapIndex` - Map index for mapped tasks ("-1" if not mapped)

### 6. Debugging Tips

- Check browser console for module loading errors
- Add `console.log` statements to verify module execution
- Check Network tab to verify JS file is served with correct Content-Type (`text/javascript`)
- If you see "Element type is invalid: undefined" (React error #306), the component is not being found on `globalThis`

### 7. Common Pitfalls

1. **Content-Type `application/json`**: Using `/api/` prefix causes Airflow to force JSON responses
2. **ES module exports alone**: Don't rely solely on `export default` - must assign to `globalThis`
3. **`const`/`let` at top level**: Use `var` or wrap in IIFE for maximum compatibility
4. **Browser caching**: Hard refresh (Cmd+Shift+R) or use incognito when testing changes
5. **Webserver restart required**: Python plugin changes require webserver restart; JS changes just need browser refresh

### 8. Airflow 3.0 Task Constraints

**No direct database access from tasks:** Airflow 3.0 prohibits direct ORM access from within tasks. If your plugin needs tasks to write data, use HTTP API calls to plugin endpoints instead.

**HTTP requests from tasks in standalone mode:** Python's `urllib` may hang indefinitely when making HTTP requests to the webserver from within task code in standalone mode. Use `aiohttp` with `asyncio.run()` instead:

```python
import asyncio
import aiohttp

async def _async_request(method: str, url: str, data: dict | None) -> tuple[int, str]:
    timeout = aiohttp.ClientTimeout(total=5)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        kwargs = {"json": data} if data else {}
        async with session.request(method, url, **kwargs) as response:
            body = await response.text()
            return response.status, body

def _api_request(method: str, url: str, data: dict | None = None) -> dict | None:
    status_code, response_body = asyncio.run(_async_request(method, url, data))
    if status_code >= 400:
        raise Exception(f"HTTP {status_code}: {response_body}")
    return json.loads(response_body) if response_body else None
```

**Use SDK imports:** Use `airflow.sdk` for imports like `get_current_context` and `timezone` to avoid deprecation warnings:
```python
from airflow.sdk import get_current_context, timezone
```

### 9. Step API Usage

The `Step` class in `task_helper.py` is used to track sub-task steps within Airflow tasks.

**Basic usage (one-liner):**
```python
from task_step_plugin.task_helper import Step

@task
def my_task():
    with Step("Data Extraction").run() as s:
        s.update(source="s3://bucket")
        data = extract()
        s.update(records=len(data))
    # Step is automatically marked DONE on exit, or FAILED on exception
```

**Separate creation and running:**
```python
@task
def my_task():
    # Step starts in PENDING state
    s = Step("Data Processing")
    # ... do some setup ...
    with s.run():
        process_data()
    # Step transitions: PENDING -> RUNNING -> DONE
```

**Available methods:**
- `update(**kwargs)` - Update step metadata (merged with existing)
- `warn()` - Mark step to complete with WARNING status instead of DONE
- `pause()` - Leave step as RUNNING on exit (for use with defer)

### 10. Authentication

The plugin uses two-tier authentication:

**Browser/UI (GET endpoints):** Protected with Airflow 3.x user JWT authentication. Users must be logged in and have read access to the DAG's task instances.

**Task API (POST/PUT/DELETE endpoints):** Protected with a shared secret stored in an Airflow Variable.

#### Setup

1. Generate a secure secret:
```bash
python -c "import secrets; print(secrets.token_urlsafe(32))"
```

2. Set the Airflow Variable:
```bash
airflow variables set task_steps_api_secret "YOUR_GENERATED_SECRET"
```

Or via the Airflow UI: Admin → Variables → Add a variable named `task_steps_api_secret`

#### How It Works

- The plugin reads the secret from the Airflow Variable `task_steps_api_secret`
- Task code (`task_helper.py`) retrieves the same secret via `Variable.get()`
- The secret is passed in the `Authorization: Bearer <secret>` header
- The plugin validates the secret using constant-time comparison

#### Security Considerations

1. **HTTPS**: Always use HTTPS in production to protect the secret in transit
2. **Secret rotation**: To rotate, update the Variable and restart affected tasks
3. **Variable access control**: Restrict who can view/edit the Variable in Airflow
4. **Audit logging**: API calls can be logged for security auditing
