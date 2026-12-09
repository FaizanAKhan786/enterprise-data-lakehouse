---
description: Daily autonomous execution workflow for the 7-day Enterprise Data Lakehouse build (Asia/Qatar)
---

# Daily Autonomous Lakehouse Execution Workflow

Execute this workflow once per scheduled day (09:00 `Asia/Qatar`) in `C:\Users\halal\.gemini\antigravity\scratch\enterprise-data-lakehouse`:

1. Check current date/time in `Asia/Qatar` (`TimeZoneInfo.ConvertTimeBySystemTimeZoneId(..., "Arab Standard Time")`).
2. Read `PROJECT_STATUS.md`, `ROADMAP.md`, and run `git log -n 10 --oneline` + `git status`.
3. Select the active day's milestone from `ROADMAP.md` (Days 1–7, Dec 10–16, 2026). Do not skip ahead or redo already-verified work.
4. Implement real, functional code (no stubs or fake outputs) for the current milestone.
5. Run relevant checks (`python -m pytest`, `docker compose`, Spark/Delta/dbt/Airflow runs as applicable for the day), inspect logs, and fix any failures before committing.
6. Update `PROJECT_STATUS.md` and `docs/acceptance_checklist.md` with only directly observed results.
7. Audit `git status` and `git diff` to ensure no `.env`, credentials, or large generated data (`data/raw`, `data/bronze`, `data/silver`, `data/gold`, `postgres_data`) are staged.
8. Commit with the milestone commit message and push to `origin main`.
9. Output the structured Daily Report (`Date`, `Milestone`, `Files created or changed`, `Features actually implemented`, `Commands/tests executed`, `Passed/failed`, `Git commit hash`, `GitHub push status`, `Verified GitHub URL`, `Remaining issues`, `Next milestone`).
