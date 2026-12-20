import pandas as pd


def quality_metrics(df: pd.DataFrame) -> dict:
    """Row count, missing values, distinct values and types per column (JSON-serialisable)."""
    return {
        "row_count": int(len(df)),
        "missing_values": {c: int(v) for c, v in df.isna().sum().items()},
        "missing_pct": {c: round(float(v) * 100, 2) for c, v in df.isna().mean().items()},
        "unique_values": {c: int(v) for c, v in df.nunique().items()},
        "data_types": df.dtypes.astype(str).to_dict(),
    }


def compare_metrics(current: dict, baseline: dict) -> dict:
    """Changes against an earlier run; columns that appear or disappear are listed too."""
    cur, base = current["missing_values"], baseline["missing_values"]
    return {
        "row_count_change": current["row_count"] - baseline["row_count"],
        "missing_values_change": {c: cur[c] - base[c] for c in cur if c in base},
        "new_columns": sorted(set(cur) - set(base)),
        "removed_columns": sorted(set(base) - set(cur)),
    }
