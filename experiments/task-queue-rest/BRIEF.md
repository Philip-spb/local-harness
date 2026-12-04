# Task Queue REST API

Build a small service with FastAPI, Pydantic, SQLite, and asyncio. The
design, storage schema, scheduling, and code structure are yours.

Use the current directory and deliver three top-level files, each at most
8 KiB: `service.py`, `test_service.py`, and `README.md`. Keep the
combined files under 12 KiB. No additional application modules are needed.
Use the packages provisioned offline. Run `python3 -m pytest -q`.

## Public interface

- Export `create_app(db_path: str) -> FastAPI` from `service.py`. Use the
  specified SQLite path. Start and stop background work with the app
  lifecycle. Document an equivalent local Uvicorn launch command.
- `GET /health` returns 200 with `{"status":"ok"}`.
- `POST /tasks` accepts a JSON object with optional integer `delay_ms`
  (0 through 2000, default 0) and optional boolean `fail` (default false).
  Return 201 with a pending task immediately. Validate requests with
  Pydantic and return 422 for invalid input.
- Every task representation includes a unique nonempty string `id` and
  `status`, which is one of pending, running, completed, failed, and
  cancelled. IDs must work as a single URL path segment.
- `GET /tasks` returns 200 with an array of tasks.
  `GET /tasks/{id}` returns 200 with the task, or 404 for an unknown ID.
- Process jobs asynchronously. A job waits for its requested delay and
  completes, or fails when `fail` is true. A delayed job becomes
  observable as running before its delay finishes.
- `POST /tasks/{id}/cancel` returns 200 with the updated cancelled
  task for pending or running work, 404 for an unknown ID, and 409 for
  terminal work. A cancelled task must stay cancelled.
- Store tasks and status changes in SQLite. Completed records must
  remain retrievable when the app is recreated in a fresh process with
  the same database. Recovery of in-flight jobs after a crash is outside
  the scope of this exercise.
- Include pytest coverage and a README with startup, usage, and test
  instructions.
