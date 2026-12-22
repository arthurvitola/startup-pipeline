# Startup Discovery ETL Pipeline

A Python ETL pipeline that extracts Brazilian Federal Revenue (RFB) CNPJ open data, filters companies opened within a given period, and estimates how many qualify as **startups** using a heuristic scoring model.

## Architecture & Fallback Strategy

The pipeline is decoupled into `extract`, `transform`, and `load` stages so it can be run via CLI today and easily integrated into **Dagster** (`@asset`) later.

1. **Extract (`src/extract.py`)**
   - **Primary source:** Attempts to reach the official RFB open data server (`dadosabertos.rfb.gov.br`) and download monthly `.zip` CSV archives.
   - **Automatic fallback:** If the RFB server is unreachable or times out, automatically switches to the **Hugging Face Parquet mirror** (`cnpjaberto/cnpj-dados-receita-brasil-2026-10`).
   - Downloads shards into `data/extract/` and reuses locally cached files on subsequent runs.
   - Explicitly filters out auxiliary domain tables (such as `qualificacoes_socios/`) so only `estabelecimentos`, `empresas`, and `socios` are downloaded.

2. **Transform (`src/transform.py`)**
   - Supports **both** `.parquet` (via PyArrow `iter_batches`) and RFB `.csv` (via Pandas `chunksize`) seamlessly to keep memory usage low.
   - Filters headquarters (`identificador_matriz_filial == "1"`) opened within `--start` and `--end`.
   - Joins company metadata (`razao_social`, `natureza_juridica`, `capital_social`) and aggregated partner records (`partner_count`, `has_corporate_partner`).
   - Applies the **Startup Score** heuristic and exports matching companies to `data/transform/startups_<start>_to_<end>.csv`.

3. **Load (`src/load.py`)**
   - Aggregates identified startups by state (`uf`) and saves the summary to `data/load/summary_startups_<start>_to_<end>.csv`.

## Startup Scoring Heuristic

Companies scoring **`>= 4`** (`STARTUP_SCORE_THRESHOLD` in `src/config.py`) are classified as likely startups:

| Signal | Points |
| --- | :---: |
| Primary CNAE in `CORE_TECH_CNAES` (SaaS, software, hosting, marketplaces, R&D) | `+3` |
| Secondary CNAE in `CORE_TECH_CNAES` | `+1` |
| Legal nature is LTDA (`2062`) or Privately Held S.A. (`2054`) | `+1` |
| Legal nature is Individual Entrepreneur / MEI (`2135`) | `-3` |
| 2 or more partners (co-founders) | `+2` |
| Has at least one corporate partner (holding, accelerator, VC/FIP) | `+2` |
| Startup keyword in trade/legal name (`tech`, `labs`, `cloud`, `pay`, `ai`, etc.) | `+1` |

## Project Structure

```text
startup-pipeline/
├── data/
│   ├── extract/        # Raw CSVs (RFB) or Parquet shards (Hugging Face)
│   ├── transform/      # Cleaned startups CSV with calculated score
│   └── load/           # Aggregated state (UF) summaries
├── src/
│   ├── __init__.py
│   ├── config.py       # URLs, repo ID, CNAEs, legal natures, scoring weights
│   ├── extract.py      # RFB primary extractor + Hugging Face Parquet fallback
│   ├── transform.py    # Batched CSV/Parquet filtering, joins, and scoring
│   └── load.py         # State-level aggregation and export
├── main.py             # CLI entrypoint
└── requirements.txt
```

## Setup

```bash
python -m venv .venv
source .venv/bin/activate  # On Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

## Usage

**Quick test (1 shard per dataset):**
```bash
python main.py --start 2026-01-01 --end 2026-01-31 --max-parts 1
```

**Full run (all 10 shards):**
```bash
python main.py --start 2026-01-01 --end 2026-01-31 --max-parts 10
```

**Custom Hugging Face mirror repo:**
```bash
python main.py --start 2026-01-01 --end 2026-01-31 --repo-id cnpjaberto/cnpj-dados-receita-brasil-2026-09
```

### CLI Arguments

| Argument | Required | Default | Description |
| --- | :---: | --- | --- |
| `--start` | Yes | — | Start date (`YYYY-MM-DD`) |
| `--end` | Yes | — | End date (`YYYY-MM-DD`) |
| `--repo-id` | No | `cnpjaberto/cnpj-dados-receita-brasil-2026-10` | Hugging Face fallback dataset ID |
| `--max-parts` | No | `10` | Max number of shards per dataset |

## Outputs

- **Transformed data:** `data/transform/startups_<start>_to_<end>.csv`
- **State summary:** `data/load/summary_startups_<start>_to_<end>.csv`