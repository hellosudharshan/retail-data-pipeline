"""Take the README screenshots from the running stack (Airflow, dbt docs, dashboard).

    pip install playwright && playwright install chromium
    python scripts/screenshots.py   # needs: make up, a few runs, and dbt docs served on :8081
"""

import os
from pathlib import Path

from playwright.sync_api import sync_playwright

OUT = Path("docs/images")


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as p:
        # CHROME_PATH lets you use an installed Chrome instead of `playwright install`
        browser = p.chromium.launch(executable_path=os.getenv("CHROME_PATH") or None)

        page = browser.new_page(viewport={"width": 1400, "height": 800})
        page.goto("http://localhost:8080/dags/retail_daily", wait_until="networkidle")
        page.wait_for_timeout(3000)
        page.keyboard.press("g")  # switch the DAG page to the graph view
        page.mouse.move(700, 700)
        page.wait_for_timeout(3000)
        page.screenshot(path=OUT / "airflow_dag.png")

        page = browser.new_page(viewport={"width": 1600, "height": 900})
        page.goto("http://localhost:8081/index.html#!/overview?g_v=1", wait_until="networkidle")
        page.wait_for_timeout(5000)
        page.screenshot(path=OUT / "dbt_lineage.png")

        page = browser.new_page(viewport={"width": 1400, "height": 1900})
        page.goto("http://localhost:8501", wait_until="networkidle")
        page.wait_for_timeout(8000)
        page.screenshot(path=OUT / "dashboard.png")

        browser.close()
    print("saved to", OUT)


if __name__ == "__main__":
    main()
