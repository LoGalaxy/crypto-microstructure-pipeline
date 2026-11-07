# Project log

Shared log for the whole group. Add an entry at the end of every work session
(Done / Blocked / Next / Time spent). Record anything that affects later work
under "Decisions and findings".

## Decisions and findings

- 2026-11-07: Python 3.11 chosen for compatibility with PySpark 3.5.x. Installed alongside the system Python (via uv), used only through the project's `.venv`.
- 2026-11-07: Repository kept private until the deadline (1 Dec 2026); to be made public afterwards.
- 2026-11-07: Raw and Parquet data are never committed (`data/` is in `.gitignore`); they are re-downloaded with the ingest script.

## Sessions

### 2026-11-07 --- T01 (Louis)
Done: GitHub repository created, folder structure, `.gitignore`, Python 3.11 virtual environment, `requirements.txt`, docs added (`docs/PROJECT_BRIEF.md`, `docs/GUIDE.md`).
Blocked: system Python was not 3.11; installed 3.11 alongside it and recreated the venv.\
Next: T02 (Kafka in Docker Compose).\
Time spent: <x>1h.