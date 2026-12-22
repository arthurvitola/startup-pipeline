"""Load module for saving aggregated startup summaries."""

from pathlib import Path

import pandas as pd

from src.config import LOAD_DIR


def save_summary(transformed_csv: Path) -> Path:
    """Aggregate startups by state (UF) and save the summary to data/load/.

    Args:
        transformed_csv: Path to the cleaned startups CSV file.

    Returns:
        Path to the generated summary CSV file.
    """
    LOAD_DIR.mkdir(parents=True, exist_ok=True)
    summary_path = LOAD_DIR / f"summary_{transformed_csv.name}"

    df = pd.read_csv(transformed_csv, sep=";", dtype=str)
    if df.empty:
        pd.DataFrame(columns=["uf", "total_startups"]).to_csv(
            summary_path, index=False, sep=";"
        )
        return summary_path

    summary_df = (
        df.groupby("uf", as_index=False)
        .size()
        .rename(columns={"size": "total_startups"})
        .sort_values("total_startups", ascending=False)
    )
    summary_df.to_csv(summary_path, index=False, sep=";")
    return summary_path