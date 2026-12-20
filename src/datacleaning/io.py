from pathlib import Path

import pandas as pd

READERS = {
    ".csv": pd.read_csv,
    ".xlsx": pd.read_excel,
    ".json": pd.read_json,
    ".parquet": pd.read_parquet,
}


def load_dataset(path: str | Path, **kwargs) -> pd.DataFrame:
    """Read CSV, Excel, JSON or Parquet into a DataFrame with normalised column names.

    Column names are trimmed, lower-cased and use underscores instead of spaces; empty or
    whitespace-only strings become missing values.
    """
    path = Path(path)
    reader = READERS.get(path.suffix.lower())
    if reader is None:
        raise ValueError(f"Unsupported file type: {path.suffix or '(none)'}")
    df = reader(path, **kwargs)
    df.columns = (
        df.columns.astype(str).str.strip().str.lower().str.replace(r"\s+", "_", regex=True)
    )
    return df.replace(r"^\s*$", pd.NA, regex=True)
