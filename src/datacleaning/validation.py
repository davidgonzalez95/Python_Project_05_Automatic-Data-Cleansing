"""Rule-based validation. Rules are a dict keyed by column name, e.g.

    {
        "amount": {"type": "numeric", "min": 0, "max": 10000, "required": True},
        "order_date": {"type": "date", "min": "2020-01-01", "max": "2025-12-31"},
        "status": {"allowed": ["paid", "pending", "cancelled"]},
    }

`validate` never changes the data; it returns the problems found per column.
"""
import pandas as pd


def validate(df: pd.DataFrame, rules: dict) -> dict[str, list[str]]:
    issues: dict[str, list[str]] = {}
    for column, rule in rules.items():
        found: list[str] = []
        if column not in df.columns:
            issues[column] = ["Column is missing"]
            continue
        values = df[column]

        missing = int(values.isna().sum())
        if missing and rule.get("required", False):
            found.append(f"{missing} missing values")

        kind = rule.get("type")
        present = values.dropna()
        if kind == "numeric":
            numbers = pd.to_numeric(present, errors="coerce")
            bad = int(numbers.isna().sum())
            if bad:
                found.append(f"{bad} values are not numbers")
            if "min" in rule and (n := int((numbers < rule["min"]).sum())):
                found.append(f"{n} values below {rule['min']}")
            if "max" in rule and (n := int((numbers > rule["max"]).sum())):
                found.append(f"{n} values above {rule['max']}")
        elif kind == "date":
            dates = pd.to_datetime(present, errors="coerce", format=rule.get("format"))
            bad = int(dates.isna().sum())
            if bad:
                found.append(f"{bad} values are not valid dates")
            if "min" in rule and (n := int((dates < pd.Timestamp(rule["min"])).sum())):
                found.append(f"{n} dates before {rule['min']}")
            if "max" in rule and (n := int((dates > pd.Timestamp(rule["max"])).sum())):
                found.append(f"{n} dates after {rule['max']}")

        if "allowed" in rule:
            outside = ~present.isin(rule["allowed"])
            if n := int(outside.sum()):
                found.append(f"{n} values not in {rule['allowed']}")

        if found:
            issues[column] = found
    return issues
