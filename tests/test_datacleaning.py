import json
from pathlib import Path

import pandas as pd
import pytest

from datacleaning import (CleaningPipeline, clean_text_columns, compare_metrics, load_dataset, parse_dates,
                          quality_metrics, remove_duplicates, validate)
from datacleaning.__main__ import main

EXAMPLES = Path(__file__).parent.parent / "examples"


@pytest.fixture
def raw():
    return load_dataset(EXAMPLES / "orders_raw.csv")


def test_load_normalises_columns_and_blanks(raw):
    assert list(raw.columns) == ["order_id", "customer_name", "order_date", "amount", "status"]
    assert raw["customer_name"].isna().sum() == 2  # empty and whitespace-only


def test_load_rejects_unknown_extension(tmp_path):
    f = tmp_path / "data.txt"
    f.write_text("a")
    with pytest.raises(ValueError, match="Unsupported"):
        load_dataset(f)


def test_load_formats_round_trip(tmp_path):
    df = pd.DataFrame({"A Col": [1, 2]})
    for ext, write in [(".parquet", df.to_parquet), (".xlsx", lambda p: df.to_excel(p, index=False)),
                       (".json", lambda p: df.to_json(p, orient="records"))]:
        p = tmp_path / f"d{ext}"
        write(p)
        assert list(load_dataset(p).columns) == ["a_col"]


def test_clean_text_keeps_missing_values(raw):
    out = clean_text_columns(raw, ["customer_name", "status"])
    assert out.loc[0, "customer_name"] == "ana garcía"
    assert out.loc[1, "status"] == "paid"
    assert out["customer_name"].isna().sum() == 2  # not turned into the text "nan"
    assert raw.loc[0, "customer_name"] == "  Ana   García"  # input untouched


def test_strip_punctuation_is_optional():
    df = pd.DataFrame({"t": ["A-1!", None]})
    assert clean_text_columns(df, strip_punctuation=True).loc[0, "t"] == "a1"
    assert clean_text_columns(df).loc[0, "t"] == "a-1!"


def test_parse_dates_turns_bad_values_into_nat(raw):
    out = parse_dates(raw, ["order_date"], fmt="%Y-%m-%d")
    assert out["order_date"].isna().sum() == 2  # month 13 and "not a date"


def test_remove_duplicates_by_key(raw):
    assert len(remove_duplicates(raw, ["order_id"])) == 8


def test_validate_reports_each_rule(raw):
    rules = json.loads((EXAMPLES / "config.json").read_text())["rules"]
    issues = validate(raw, rules)
    assert issues["amount"] == ["2 missing values", "1 values are not numbers", "1 values below 0", "1 values above 10000"]
    assert issues["order_date"] == ["2 values are not valid dates"]
    assert issues["customer_name"] == ["2 missing values"]
    assert "order_id" not in issues
    assert validate(raw, {"nope": {}}) == {"nope": ["Column is missing"]}


def test_pipeline_logs_steps_and_stops_on_error(raw):
    def boom(df):
        raise RuntimeError("bad step")

    out, log = (CleaningPipeline().add_step("dedupe", lambda d: remove_duplicates(d, ["order_id"]))
                .add_step("boom", boom).add_step("never", lambda d: d.iloc[:0]).run(raw))
    assert [(s.step, s.status) for s in log] == [("dedupe", "success"), ("boom", "failed")]
    assert log[0].rows_before == 9 and log[0].rows_after == 8
    assert log[1].error == "bad step"
    assert len(out) == 8  # data as it was before the failing step


def test_quality_metrics_and_comparison(raw):
    before = quality_metrics(raw)
    after = quality_metrics(remove_duplicates(raw).drop(columns=["status"]))
    assert before["row_count"] == 9 and before["missing_values"]["amount"] == 2
    diff = compare_metrics(after, before)
    assert diff["row_count_change"] == -1
    assert diff["removed_columns"] == ["status"]
    json.dumps(before)  # serialisable


def test_command_line(tmp_path, capsys):
    out, report = tmp_path / "clean.csv", tmp_path / "report.json"
    code = main([str(EXAMPLES / "orders_raw.csv"), "--config", str(EXAMPLES / "config.json"),
                 "--output", str(out), "--report", str(report)])
    assert code == 0
    assert len(pd.read_csv(out)) == 8
    r = json.loads(report.read_text())
    assert [s["step"] for s in r["steps"]] == ["clean_text", "parse_dates", "remove_duplicates"]
    assert r["issues_after"]["status"] == ["1 values not in ['paid', 'pending', 'cancelled']"]
    assert "9 rows in, 8 rows out" in capsys.readouterr().out
