"""Cleaning steps. Each takes a DataFrame and returns a new one (the input is not modified)."""
from collections.abc import Iterable

import pandas as pd


def remove_duplicates(df: pd.DataFrame, subset: Iterable[str] | None = None) -> pd.DataFrame:
    return df.drop_duplicates(subset=list(subset) if subset else None).reset_index(drop=True)


def parse_dates(df: pd.DataFrame, columns: Iterable[str], fmt: str | None = None) -> pd.DataFrame:
    """Convert columns to datetime; values that are not valid dates become NaT."""
    df = df.copy()
    for column in columns:
        df[column] = pd.to_datetime(df[column], errors="coerce", format=fmt)
    return df


def clean_text_columns(
    df: pd.DataFrame,
    columns: Iterable[str] | None = None,
    lower: bool = True,
    strip_punctuation: bool = False,
) -> pd.DataFrame:
    """Trim, collapse inner spaces and optionally lower-case text. Missing values stay missing."""
    df = df.copy()
    if columns is None:
        columns = df.select_dtypes(include=["object", "string"]).columns
    for column in columns:
        if column not in df.columns:
            continue
        text = df[column].astype("string").str.strip().str.replace(r"\s+", " ", regex=True)
        if lower:
            text = text.str.lower()
        if strip_punctuation:
            text = text.str.replace(r"[^\w\s]", "", regex=True)
        df[column] = text.replace("", pd.NA)
    return df
