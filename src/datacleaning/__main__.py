"""Command line: clean a file with a JSON config and write the result plus a quality report.

    python -m datacleaning examples/orders_raw.csv --config examples/config.json \
        --output clean.csv --report report.json
"""
import argparse
import dataclasses
import json
from pathlib import Path

from . import CleaningPipeline, clean_text_columns, load_dataset, parse_dates, quality_metrics, remove_duplicates, validate


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="datacleaning", description=__doc__.splitlines()[0])
    parser.add_argument("input")
    parser.add_argument("--config", required=True, help="JSON with date_columns, text_columns, key_columns and rules")
    parser.add_argument("--output", required=True)
    parser.add_argument("--report", required=True)
    args = parser.parse_args(argv)

    config = json.loads(Path(args.config).read_text(encoding="utf-8"))
    raw = load_dataset(args.input)

    pipeline = (
        CleaningPipeline()
        .add_step("clean_text", lambda d: clean_text_columns(d, config.get("text_columns")))
        .add_step("parse_dates", lambda d: parse_dates(d, config.get("date_columns", [])))
        .add_step("remove_duplicates", lambda d: remove_duplicates(d, config.get("key_columns")))
    )
    clean, log = pipeline.run(raw)

    report = {
        "steps": [dataclasses.asdict(s) for s in log],
        "issues_before": validate(raw, config.get("rules", {})),
        "issues_after": validate(clean, config.get("rules", {})),
        "quality_before": quality_metrics(raw),
        "quality_after": quality_metrics(clean),
    }
    Path(args.report).write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    clean.to_csv(args.output, index=False)

    failed = [s for s in log if s.status == "failed"]
    print(f"{len(raw)} rows in, {len(clean)} rows out; report written to {args.report}")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
