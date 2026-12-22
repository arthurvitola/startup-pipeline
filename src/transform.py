"""Transformation module: CSV/Parquet filtering, joining, and scoring."""

from pathlib import Path
import re

import pandas as pd
import pyarrow.parquet as pq

from src.config import (
    COMPANIES_COLS,
    CORE_TECH_CNAES,
    ESTABLISHMENTS_COLS,
    MEI_LEGAL_NATURE,
    PARTNERS_COLS,
    STARTUP_KEYWORDS_PATTERN,
    STARTUP_LEGAL_NATURES,
    STARTUP_SCORE_THRESHOLD,
    TRANSFORM_DIR,
)

KEYWORD_REGEX = re.compile(STARTUP_KEYWORDS_PATTERN, flags=re.IGNORECASE)

ESTABLISHMENT_FIELDS = [
    "cnpj_basico",
    "cnpj_ordem",
    "cnpj_dv",
    "identificador_matriz_filial",
    "nome_fantasia",
    "situacao_cadastral",
    "data_inicio_atividade",
    "cnae_fiscal_principal",
    "cnae_fiscal_secundaria",
    "uf",
]

COMPANY_FIELDS = [
    "cnpj_basico",
    "razao_social",
    "natureza_juridica",
    "capital_social",
    "porte_empresa",
]

PARTNER_FIELDS = [
    "cnpj_basico",
    "identificador_socio",
]


def _iter_file_chunks(
    file_path: Path,
    csv_all_cols: list[str],
    desired_cols: list[str],
    batch_size: int = 200_000,
):
    """Yield pandas DataFrame chunks from either a Parquet or RFB CSV file."""
    if file_path.suffix.lower() == ".parquet":
        parquet_file = pq.ParquetFile(file_path)
        available = set(parquet_file.schema_arrow.names)
        cols_to_read = [col for col in desired_cols if col in available]
        for batch in parquet_file.iter_batches(
            batch_size=batch_size, columns=cols_to_read
        ):
            yield batch.to_pandas()
    else:
        col_indices = [
            csv_all_cols.index(col)
            for col in desired_cols
            if col in csv_all_cols
        ]
        reader = pd.read_csv(
            file_path,
            sep=";",
            header=None,
            names=csv_all_cols,
            usecols=col_indices,
            dtype=str,
            encoding="latin-1",
            chunksize=batch_size,
            low_memory=False,
        )
        yield from reader


def filter_establishments_by_period(
    file_paths: list[Path],
    start_date: str,
    end_date: str,
    batch_size: int = 200_000,
) -> pd.DataFrame:
    """Filter establishment files by opening date and HQ indicator."""
    start_clean = start_date.replace("-", "")
    end_clean = end_date.replace("-", "")
    filtered_chunks: list[pd.DataFrame] = []

    for file_path in file_paths:
        for chunk in _iter_file_chunks(
            file_path, ESTABLISHMENTS_COLS, ESTABLISHMENT_FIELDS, batch_size
        ):
            if chunk.empty or "data_inicio_atividade" not in chunk.columns:
                continue

            dates_clean = (
                chunk["data_inicio_atividade"]
                .astype(str)
                .str.replace("-", "", regex=False)
                .str.slice(0, 8)
            )
            mask = (dates_clean >= start_clean) & (dates_clean <= end_clean)

            if "identificador_matriz_filial" in chunk.columns:
                mask &= chunk["identificador_matriz_filial"].astype(str) == "1"

            matched = chunk.loc[mask].copy()
            if not matched.empty:
                matched["cnpj_basico"] = matched["cnpj_basico"].astype(str)
                filtered_chunks.append(matched)

    if not filtered_chunks:
        return pd.DataFrame(columns=ESTABLISHMENT_FIELDS)

    return pd.concat(filtered_chunks, ignore_index=True)


def load_matching_companies(
    file_paths: list[Path],
    base_cnpjs: set[str],
    batch_size: int = 200_000,
) -> pd.DataFrame:
    """Load company records matching the filtered base CNPJs."""
    matched_chunks: list[pd.DataFrame] = []

    for file_path in file_paths:
        for chunk in _iter_file_chunks(
            file_path, COMPANIES_COLS, COMPANY_FIELDS, batch_size
        ):
            if chunk.empty or "cnpj_basico" not in chunk.columns:
                continue

            chunk["cnpj_basico"] = chunk["cnpj_basico"].astype(str)
            matched = chunk.loc[chunk["cnpj_basico"].isin(base_cnpjs)].copy()
            if not matched.empty:
                matched_chunks.append(matched)

    if not matched_chunks:
        return pd.DataFrame(columns=COMPANY_FIELDS)

    return pd.concat(matched_chunks, ignore_index=True)


def aggregate_partners(
    file_paths: list[Path],
    base_cnpjs: set[str],
    batch_size: int = 200_000,
) -> pd.DataFrame:
    """Aggregate total partner count and corporate partner flag per CNPJ."""
    matched_chunks: list[pd.DataFrame] = []

    for file_path in file_paths:
        for chunk in _iter_file_chunks(
            file_path, PARTNERS_COLS, PARTNER_FIELDS, batch_size
        ):
            if chunk.empty or "cnpj_basico" not in chunk.columns:
                continue

            chunk["cnpj_basico"] = chunk["cnpj_basico"].astype(str)
            matched = chunk.loc[chunk["cnpj_basico"].isin(base_cnpjs)].copy()
            if not matched.empty:
                matched_chunks.append(matched)

    if not matched_chunks:
        return pd.DataFrame(
            columns=["cnpj_basico", "partner_count", "has_corporate_partner"]
        )

    partners_df = pd.concat(matched_chunks, ignore_index=True)
    partners_df["is_corporate"] = (
        partners_df["identificador_socio"].astype(str) == "1"
    )

    return (
        partners_df.groupby("cnpj_basico", as_index=False)
        .agg(
            partner_count=("identificador_socio", "count"),
            has_corporate_partner=("is_corporate", "any"),
        )
    )


def calculate_startup_score(row: pd.Series) -> int:
    """Compute a heuristic score to estimate if a company is a startup."""
    score = 0

    primary_cnae = str(row.get("cnae_fiscal_principal", ""))
    secondary_cnaes = str(row.get("cnae_fiscal_secundaria", ""))
    legal_nature = str(row.get("natureza_juridica", ""))
    company_name = (
        f"{row.get('nome_fantasia', '')} {row.get('razao_social', '')}"
    )
    partner_count = int(row.get("partner_count", 0) or 0)
    has_corporate_partner = bool(row.get("has_corporate_partner", False))

    if primary_cnae in CORE_TECH_CNAES:
        score += 3
    elif any(cnae in secondary_cnaes for cnae in CORE_TECH_CNAES):
        score += 1

    if legal_nature in STARTUP_LEGAL_NATURES:
        score += 1
    elif legal_nature == MEI_LEGAL_NATURE:
        score -= 3

    if partner_count >= 2:
        score += 2
    if has_corporate_partner:
        score += 2

    if KEYWORD_REGEX.search(company_name):
        score += 1

    return score


def run_transform(
    raw_files: dict[str, list[Path]],
    start_date: str,
    end_date: str,
) -> Path:
    """Run the transformation stage and save clean CSV to data/transform/."""
    TRANSFORM_DIR.mkdir(parents=True, exist_ok=True)
    output_path = TRANSFORM_DIR / f"startups_{start_date}_to_{end_date}.csv"

    establishments_df = filter_establishments_by_period(
        raw_files["establishments"], start_date, end_date
    )
    if establishments_df.empty:
        establishments_df.to_csv(output_path, index=False, sep=";")
        return output_path

    base_cnpjs = set(establishments_df["cnpj_basico"].dropna().unique())
    companies_df = load_matching_companies(raw_files["companies"], base_cnpjs)
    partners_agg_df = aggregate_partners(raw_files["partners"], base_cnpjs)

    merged_df = establishments_df.merge(
        companies_df, on="cnpj_basico", how="left"
    )
    merged_df = merged_df.merge(partners_agg_df, on="cnpj_basico", how="left")

    merged_df["partner_count"] = pd.to_numeric(
        merged_df["partner_count"], errors="coerce"
    ).fillna(0).astype(int)
    merged_df["has_corporate_partner"] = (
        merged_df["has_corporate_partner"].eq(True)
    )

    merged_df["startup_score"] = merged_df.apply(
        calculate_startup_score, axis=1
    )
    merged_df["is_startup"] = (
        merged_df["startup_score"] >= STARTUP_SCORE_THRESHOLD
    )

    startups_df = merged_df.loc[merged_df["is_startup"]].copy()
    startups_df.to_csv(output_path, index=False, sep=";")

    print(
        f"Identified {len(startups_df)} likely startups "
        f"out of {len(merged_df)} establishments."
    )
    return output_path