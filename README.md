# Startup Pipeline (CNPJ ETL)

An automated, PEP 8–compliant Python ETL pipeline that identifies likely startups opened in Brazil within a given date range using public Brazilian Federal Revenue (RFB) CNPJ data.

Currently powered by **Parquet** mirrors hosted on **Hugging Face** (`cnpjaberto/cnpj-dados-receita-brasil-2026-10`) for fast, reliable, low-memory processing via **PyArrow** and **Pandas**, with zero dependency on Google Cloud or unstable government HTTP servers.

---

## Project Structure

```text
startup-pipeline/
├── data/
│   ├── extract/        # Downloaded Parquet shards (cached locally)
│   ├── transform/      # Cleaned & scored startups CSV per period
│   └── load/           # Aggregated state (UF) summaries
├── src/
│   ├── __init__.py
│   ├── config.py       # Paths, HF repo ID, CNAEs, legal natures, and scoring rules
│   ├── extract.py      # Dynamic Hugging Face Parquet discovery & download
│   ├── transform.py    # Batched PyArrow reading, joining, and Startup Score
│   └── load.py         # Aggregated summary generation by state (UF)
├── main.py             # CLI entrypoint (ready to be wrapped in Dagster assets)
└── requirements.txt
```

---

## How It Works

1. **Extract (`src/extract.py`)**
   - Lists available `.parquet` files in the configured Hugging Face dataset repository (`cnpjaberto/cnpj-dados-receita-brasil-2026-10`).
   - Downloads the requested number of shards (`--max-parts`) for `estabelecimentos`, `empresas`, and `socios` into `data/extract/`.
   - Uses local caching: if a shard already exists locally, the download is skipped.
2. **Transform (`src/transform.py`)**
   - Streams Parquet files in batches (`batch_size=200_000`) using PyArrow to keep RAM usage low.
   - Filters `estabelecimentos` to **headquarters** (`identificador_matriz_filial == "1"`) opened within `--start` and `--end`.
   - Joins matching records with `empresas` (legal nature, corporate name) and aggregated `socios` (partner count, corporate partner flag).
   - Calculates a heuristic **`startup_score`** and keeps rows with `startup_score >= 4`.
3. **Load (`src/load.py`)**
   - Reads the transformed CSV from `data/transform/`.
   - Aggregates total likely startups by state (`uf`) and writes the summary CSV to `data/load/`.

---

## Startup Scoring Heuristic

Because official CNPJ data does not include an `is_startup` flag, the pipeline applies a configurable point system defined in `src/config.py`:

| Rule | Condition | Points |
| :--- | :--- | :---: |
| Primary CNAE | In `CORE_TECH_CNAES` (SaaS, software, portals, marketplaces, R&D) | `+3` |
| Secondary CNAE | Contains a `CORE_TECH_CNAES` code | `+1` |
| Legal Nature | `LTDA` (`2062`) or `S.A. Fechada` (`2054`) | `+1` |
| MEI / Individual | `2135` (high freelancer/PJ noise) | `-3` |
| Co-founders | `partner_count >= 2` | `+2` |
| Corporate Partner | At least one PJ partner (e.g., holding, fund, accelerator) | `+2` |
| Name Keywords | Matches tech/startup keywords (`tech`, `labs`, `app`, `cloud`, `pay`, `ai`, etc.) | `+1` |

**Threshold:** `startup_score >= 4`

---

## Setup & Usage

### 1. Install dependencies
```bash
pip install -r requirements.txt
```

### 2. Run a quick test (1 shard per dataset)
```bash
python main.py --start 2026-01-01 --end 2026-01-31 --max-parts 1
```

### 3. Run the full dataset (up to 10 shards per dataset)
```bash
python main.py --start 2026-01-01 --end 2026-01-31 --max-parts 10
```

### Optional CLI flags
- `--repo-id`: Override the Hugging Face dataset repository ID.
- `--max-parts`: Number of Parquet shards to download per dataset (default: `10`).

---

## Outputs

- **Transformed data:** `data/transform/startups_<start>_to_<end>.csv`
- **State summary:** `data/load/summary_startups_<start>_to_<end>.csv`

---

## Roadmap

- Fix `socios` file matching in `src/extract.py` to avoid picking up `qualificacoes_socios/qualificacoes.parquet`.
- Add strict `dropna`/numeric casting to remove Pandas `FutureWarning` messages.
- Wrap `run_extract`, `run_transform`, and `save_summary` as **Dagster `@asset`** definitions with period partitions.