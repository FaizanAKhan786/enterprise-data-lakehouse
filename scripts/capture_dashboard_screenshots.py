"""Launch Streamlit dashboard headlessly and capture genuine PNG screenshots with Playwright."""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
import time
import urllib.request
from pathlib import Path


def _wait_for_server(url: str, timeout_sec: int = 30) -> None:
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=2) as resp:
                if resp.status == 200:
                    return
        except Exception:
            time.sleep(0.75)
    raise TimeoutError(f"Streamlit server at {url} did not respond within {timeout_sec}s")


def capture_screenshots(output_dir: Path, port: int = 8519) -> list[Path]:
    """Start headless Streamlit server, capture tab screenshots via Playwright, and stop cleanly."""
    from playwright.sync_api import sync_playwright  # type: ignore[import-not-found]

    output_dir.mkdir(parents=True, exist_ok=True)
    streamlit_bin = Path(sys.executable).parent / (
        "streamlit.exe" if sys.platform == "win32" else "streamlit"
    )
    if not streamlit_bin.exists():
        venv_st = Path(".venv/Scripts/streamlit.exe" if sys.platform == "win32" else ".venv/bin/streamlit")
        streamlit_bin = venv_st if venv_st.exists() else Path("streamlit")

    url = f"http://127.0.0.1:{port}"
    env = os.environ.copy()
    env["BROWSER"] = "none"
    env["PYTHONPATH"] = str(Path.cwd())
    proc = subprocess.Popen(
        [
            str(streamlit_bin),
            "run",
            "dashboard/app.py",
            "--server.headless",
            "true",
            "--server.port",
            str(port),
            "--server.address",
            "127.0.0.1",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=env,
    )

    captured: list[Path] = []
    try:
        _wait_for_server(url, timeout_sec=35)
        time.sleep(2.0)
        with sync_playwright() as p:
            browser = p.chromium.launch(headless=True)
            page = browser.new_page(viewport={"width": 1600, "height": 960})
            page.goto(url, wait_until="domcontentloaded", timeout=30000)
            page.wait_for_selector('[data-testid="stMetric"]', timeout=30000)
            time.sleep(2.0)

            exec_png = output_dir / "dashboard_executive_kpis.png"
            page.screenshot(path=str(exec_png), full_page=False)
            captured.append(exec_png)

            tab_targets = [
                ("3. Customer Cohorts & CLV", "dashboard_customer_cohorts.png"),
                ("4. Profitability & Products", "dashboard_profitability_products.png"),
                ("6. Pipeline Quality & Audit", "dashboard_pipeline_audit.png"),
            ]
            for tab_label, filename in tab_targets:
                page.get_by_role("tab", name=tab_label).click()
                time.sleep(3.0)
                out_path = output_dir / filename
                page.screenshot(path=str(out_path), full_page=False)
                captured.append(out_path)

            browser.close()
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=8)
        except subprocess.TimeoutExpired:
            proc.kill()

    return captured


def main() -> int:
    parser = argparse.ArgumentParser(description="Capture Streamlit dashboard screenshots.")
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("docs/screenshots"),
        help="Destination folder for PNG screenshots.",
    )
    parser.add_argument("--port", type=int, default=8519)
    args = parser.parse_args()

    paths = capture_screenshots(output_dir=args.output_dir, port=args.port)
    for path in paths:
        print(f"Captured screenshot: {path} ({path.stat().st_size} bytes)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
