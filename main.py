"""CLI entrypoint for the Hugging Face Parquet startup ETL pipeline."""

import argparse

from src.config import HF_REPO_ID
from src.extract import run_extract
from src.load import save_summary
from src.transform import run_transform


def parse_args() -> argparse.Namespace:
    """Parse command-line arguments for the pipeline execution."""
    parser = argparse.ArgumentParser(
        description="Download CNPJ Parquet data from HF and score startups."
    )
    parser.add_argument(
        "--start",
        required=True,
        help="Start date in YYYY-MM-DD format (e.g., 2026-01-01).",
    )
    parser.add_argument(
        "--end",
        required=True,
        help="End date in YYYY-MM-DD format (e.g., 2026-01-31).",
    )
    parser.add_argument(
        "--repo-id",
        default=HF_REPO_ID,
        help="Hugging Face dataset repo ID.",
    )
    parser.add_argument(
        "--max-parts",
        type=int,
        default=10,
        help="Maximum number of Parquet shards per dataset.",
    )
    return parser.parse_args()


def main() -> None:
    """Orchestrate extract, transform, and load stages."""
    args = parse_args()

    print(f"Starting extraction from Hugging Face ({args.repo_id})...")
    raw_files = run_extract(
        repo_id=args.repo_id,
        max_parts=args.max_parts,
    )

    print("Running transformation and startup scoring...")
    transformed_path = run_transform(
        raw_files=raw_files,
        start_date=args.start,
        end_date=args.end,
    )

    print("Generating state summary...")
    summary_path = save_summary(transformed_path)

    print(f"Transform completed: {transformed_path}")
    print(f"Summary saved to: {summary_path}")


if __name__ == "__main__":
    main()