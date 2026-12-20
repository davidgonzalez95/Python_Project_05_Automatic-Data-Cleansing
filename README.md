# Automated Data Cleaning Pipeline with Python and pandas

A small, tested Python package (`datacleaning`) with reusable building blocks for the first steps of any data
project: load a file whatever its format, check it against rules, clean it with a logged pipeline, and measure
its quality before and after. It runs as a library or from the command line.

## Table of Contents

1. [Why](#why)
2. [Architecture](#architecture)
3. [Project Structure](#project-structure)
4. [Quick Start](#quick-start)
5. [Components](#components)
6. [Example Run](#example-run)
7. [Tests](#tests)

## Why

Most cleaning code is rewritten for every new dataset. Here each step is a plain function
(`DataFrame -> DataFrame`) that never modifies its input, the rules live in a JSON file instead of in the
code, and every run leaves a report that says what changed and what is still wrong.

## Architecture

<img src="Pictures/Architecture_Project_05.png" alt="image" width="550" height="auto">

## Project Structure

```
src/datacleaning/
  io.py           load_dataset: CSV, Excel, JSON, Parquet with normalised column names
  validation.py   validate: rules per column (type, range, dates, allowed values, required)
  steps.py        remove_duplicates, parse_dates, clean_text_columns
  pipeline.py     CleaningPipeline: ordered steps with a log, stops safely on errors
  quality.py      quality_metrics and compare_metrics
  __main__.py     command line
examples/         a messy sample file and its config
tests/            pytest suite
```

## Quick Start

```bash
pip install -e ".[dev]"

python -m datacleaning examples/orders_raw.csv --config examples/config.json \
    --output clean.csv --report report.json
```

As a library:

```python
from datacleaning import CleaningPipeline, clean_text_columns, load_dataset, parse_dates, remove_duplicates, validate

df = load_dataset("orders.xlsx")
issues = validate(df, {"amount": {"type": "numeric", "min": 0, "required": True}})

clean, log = (
    CleaningPipeline()
    .add_step("clean_text", clean_text_columns)
    .add_step("parse_dates", lambda d: parse_dates(d, ["order_date"]))
    .add_step("remove_duplicates", lambda d: remove_duplicates(d, ["order_id"]))
    .run(df)
)
```

## Components

### Loading: `load_dataset`

Picks the pandas reader from the file extension (`.csv`, `.xlsx`, `.json`, `.parquet`), trims and lower-cases
column names, replaces spaces with underscores, and turns empty or whitespace-only strings into missing values.
Any other extension raises a clear error.

### Validation: `validate`

Rules are a dictionary keyed by column, usually stored as JSON:

```json
{
  "amount":     {"type": "numeric", "min": 0, "max": 10000, "required": true},
  "order_date": {"type": "date", "min": "2020-01-01", "max": "2025-12-31"},
  "status":     {"allowed": ["paid", "pending", "cancelled"]}
}
```

It returns only the columns with problems, for example
`{"amount": ["1 values below 0"]}`. A column named in the rules but absent from the data is reported as missing.
Validation never changes the data.

### Cleaning steps

| Step | What it does |
| --- | --- |
| `clean_text_columns` | Trims, collapses repeated spaces, lower-cases; optional punctuation removal. Missing values stay missing (they are not turned into the text `"nan"`). |
| `parse_dates` | Converts columns to dates; impossible values (month 13, free text) become missing instead of failing. |
| `remove_duplicates` | Drops exact duplicates, or duplicates on the key columns you give. |

### Pipeline: `CleaningPipeline`

Runs named steps in order and returns the cleaned data plus a log with rows before and after, duration and
status of each step. If a step raises, the pipeline stops and returns the data as it was before that step, with
the error in the log.

### Monitoring: `quality_metrics` and `compare_metrics`

Row count, missing values (count and %), distinct values and data types per column, as JSON-ready dictionaries.
`compare_metrics` gives the change against an earlier run, including columns that appeared or disappeared.

## Example Run

[`examples/orders_raw.csv`](examples/orders_raw.csv) is a small made-up file with typical problems: messy
spacing and case, a duplicated order, an impossible date, text in a numeric column, a negative amount and an
unknown status.

```
$ python -m datacleaning examples/orders_raw.csv --config examples/config.json --output clean.csv --report report.json
9 rows in, 8 rows out; report written to report.json
```

| Problem | Before | After |
| --- | --- | --- |
| Duplicated `order_id` 1003 | 9 rows | 8 rows |
| `status` values outside the allowed list | 6 (`Paid`, `PAID`, `Pending`...) | 1 (`refunded`, a real business case to review) |
| `order_date` values that are not dates | 2 | 0 (now missing, and reported as such) |
| `amount` problems | not numeric, below 0, above 10000 | still reported: they need a business decision, not automatic fixing |

The report also contains the step log and the full quality metrics before and after.

## Tests

```bash
pytest -q
```

The suite covers every function and the command line against the example file. GitHub Actions runs it on every
push and pull request.
