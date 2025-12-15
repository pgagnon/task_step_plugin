"""Task Steps Plugin for Airflow UI - adds a Steps tab to Task Instance page."""
from __future__ import annotations

# Note: Table creation is handled by plugin.py on the webserver side.
# Tasks cannot access the database directly in Airflow 3.0.
