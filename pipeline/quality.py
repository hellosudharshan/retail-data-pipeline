"""Data quality checks with Great Expectations.

Two layers are checked:
- raw:   the landed Parquet files of each day, BEFORE they are loaded into DuckDB
- marts: the star schema tables, AFTER transformation

Each table has a "critical" suite and a "warning" suite.
- critical failure -> exit code 1 -> the Airflow task fails -> the DAG stops
- warning failure  -> only reported (these are the known data problems that the
  pipeline handles, e.g. duplicate rows or missing quantities going to quarantine)

The full report is saved as HTML (Great Expectations Data Docs) in
data/quality/raw/<day>/index.html and data/quality/marts/index.html, plus a short
JSON summary next to each.

    python -m pipeline.quality raw --dates 2026-11-29,2026-11-30
    python -m pipeline.quality marts
"""

import argparse
import copy
import json
import os
import sys
from datetime import date

os.environ.setdefault("GX_ANALYTICS_ENABLED", "False")  # no usage tracking calls

import duckdb  # noqa: E402
import great_expectations as gx  # noqa: E402
import great_expectations.expectations as gxe  # noqa: E402
import pandas as pd  # noqa: E402

from pipeline import config  # noqa: E402

ORDER_COLUMNS = ["order_line_id", "order_id", "order_ts", "customer_id", "store_id",
                 "product_id", "quantity", "unit_price"]

RAW_CHECKS = {
    "orders": {
        "critical": [
            gxe.ExpectTableRowCountToBeBetween(min_value=1, max_value=100_000),
            gxe.ExpectTableColumnsToMatchSet(column_set=ORDER_COLUMNS),
            gxe.ExpectColumnValuesToNotBeNull(column="order_line_id"),
            gxe.ExpectColumnValuesToNotBeNull(column="order_ts"),
            gxe.ExpectColumnValuesToNotBeNull(column="product_id"),
            gxe.ExpectColumnValuesToBeBetween(column="unit_price", min_value=0.01,
                                              max_value=100_000),
        ],
        "warning": [  # known problems the pipeline fixes or quarantines
            gxe.ExpectColumnValuesToBeUnique(column="order_line_id"),
            gxe.ExpectColumnValuesToNotBeNull(column="quantity", mostly=0.99),
            gxe.ExpectColumnValuesToNotBeNull(column="store_id", mostly=0.99),
            gxe.ExpectColumnValuesToNotBeNull(column="customer_id", mostly=0.95),
        ],
    },
    "customers": {
        "critical": [
            gxe.ExpectTableRowCountToBeBetween(min_value=1),
            gxe.ExpectColumnValuesToNotBeNull(column="customer_id"),
            gxe.ExpectColumnValuesToBeUnique(column="customer_id"),
            gxe.ExpectColumnValuesToNotBeNull(column="updated_at"),
        ],
        "warning": [gxe.ExpectColumnValuesToNotBeNull(column="email", mostly=0.9)],
    },
    "weather": {
        "critical": [
            gxe.ExpectTableRowCountToEqual(value=5),
            gxe.ExpectColumnValuesToBeBetween(column="temperature_max_c", min_value=-10,
                                              max_value=55),
        ],
        "warning": [
            gxe.ExpectColumnValuesToBeBetween(column="precipitation_mm", min_value=0,
                                              max_value=500),
        ],
    },
}

MART_CHECKS = {
    "marts.fct_sales": {
        "critical": [
            gxe.ExpectTableRowCountToBeBetween(min_value=1),
            gxe.ExpectColumnValuesToBeUnique(column="order_line_id"),
            gxe.ExpectColumnValuesToNotBeNull(column="customer_sk"),
            gxe.ExpectColumnValuesToBeBetween(column="quantity", min_value=1, max_value=100),
            gxe.ExpectColumnValuesToBeBetween(column="revenue", min_value=0.01),
        ],
        "warning": [  # more than 10% late lines would mean the source is lagging
            gxe.ExpectColumnValuesToBeInSet(column="is_late_arriving", value_set=[False],
                                            mostly=0.9),
        ],
    },
    "marts.dim_customer": {
        "critical": [gxe.ExpectColumnValuesToBeUnique(column="customer_sk")],
        "warning": [],
    },
}


def _raw_frames(day: date) -> dict[str, pd.DataFrame]:
    return {entity: pd.read_parquet(config.RAW_DIR / entity / f"dt={day}" / "data.parquet")
            for entity in RAW_CHECKS}


def _mart_frames() -> dict[str, pd.DataFrame]:
    con = duckdb.connect(str(config.WAREHOUSE), read_only=True)
    try:
        return {table: con.sql(f"SELECT * FROM {table}").df() for table in MART_CHECKS}
    finally:
        con.close()


def validate(layer: str, frames: dict[str, pd.DataFrame], checks: dict) -> dict:
    """Run every suite, write the HTML report, return a summary."""
    report_dir = config.QUALITY_DIR / layer
    report_dir.mkdir(parents=True, exist_ok=True)
    context = gx.get_context(mode="ephemeral")
    context.add_data_docs_site(site_name=layer, site_config={
        "class_name": "SiteBuilder",
        "store_backend": {"class_name": "TupleFilesystemStoreBackend",
                          "base_directory": str(report_dir)},
        "site_index_builder": {"class_name": "DefaultSiteIndexBuilder"},
    })
    source = context.data_sources.add_pandas("pandas")

    summary = {"layer": layer, "critical_failures": [], "warnings": [], "checks": 0}
    for table, suites in checks.items():
        batch = source.add_dataframe_asset(table).add_batch_definition_whole_dataframe("all")
        for severity, expectations in suites.items():
            if not expectations:
                continue
            name = f"{table}.{severity}"
            suite = context.suites.add(gx.ExpectationSuite(
                name=name, expectations=[copy.copy(e) for e in expectations]))
            definition = context.validation_definitions.add(
                gx.ValidationDefinition(name=name, data=batch, suite=suite))
            checkpoint = context.checkpoints.add(gx.Checkpoint(
                name=name, validation_definitions=[definition],
                actions=[gx.checkpoint.UpdateDataDocsAction(name="html")]))
            result = checkpoint.run(batch_parameters={"dataframe": frames[table]})
            for run in result.run_results.values():
                for check in run.results:
                    summary["checks"] += 1
                    if not check.success:
                        label = f"{name}: {check.expectation_config.type}" \
                                f"({check.expectation_config.kwargs.get('column', '')})"
                        key = "critical_failures" if severity == "critical" else "warnings"
                        summary[key].append(label)

    summary["passed"] = not summary["critical_failures"]
    summary["report"] = str(report_dir / "index.html")
    (report_dir / "summary.json").write_text(json.dumps(summary, indent=2))
    return summary


def main(argv=None):
    parser = argparse.ArgumentParser(prog="pipeline.quality")
    parser.add_argument("layer", choices=["raw", "marts"])
    parser.add_argument("--dates", default="", help="comma-separated days (raw only)")
    args = parser.parse_args(argv)

    if args.layer == "raw":
        days = [date.fromisoformat(d) for d in args.dates.split(",") if d]
        if not days:
            parser.error("--dates is required for the raw layer")
        summaries = [validate(f"raw/{day}", _raw_frames(day), RAW_CHECKS) for day in days]
    else:
        summaries = [validate("marts", _mart_frames(), MART_CHECKS)]

    print(json.dumps(summaries, indent=2))
    if not all(s["passed"] for s in summaries):
        print("CRITICAL data quality check failed - stopping the pipeline.", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
