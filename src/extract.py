"""Extraction module with RFB primary source and Hugging Face fallback."""

from pathlib import Path
import re
import zipfile

from huggingface_hub import HfApi, hf_hub_download
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from src.config import (
    EXTRACT_DIR,
    HF_REPO_ID,
    LOAD_DIR,
    RFB_BASE_URL,
    TRANSFORM_DIR,
)

DATASET_PREFIXES = ("Estabelecimentos", "Empresas", "Socios")
PREFIX_TO_KEY = {
    "Estabelecimentos": "establishments",
    "Empresas": "companies",
    "Socios": "partners",
}

# Specific path matchers to avoid domain tables (e.g., qualificacoes_socios/)
HF_DATASET_MATCHERS = {
    "establishments": ("estabelecimentos/", "estabelecimentos"),
    "companies": ("empresas/", "empresas"),
    "partners": ("socios/",),
}

PROBE_TIMEOUT = 10
CONNECT_TIMEOUT = 15
READ_TIMEOUT = 120
CHUNK_SIZE = 1024 * 1024  # 1 MB

DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/120.0.0.0 Safari/537.36"
    )
}


def ensure_directories() -> None:
    """Create the pipeline directory structure if it does not exist."""
    for directory in (EXTRACT_DIR, TRANSFORM_DIR, LOAD_DIR):
        directory.mkdir(parents=True, exist_ok=True)


def build_http_session(retries: int = 1) -> requests.Session:
    """Create a requests session with short retry logic and headers."""
    session = requests.Session()
    session.headers.update(DEFAULT_HEADERS)

    retry_strategy = Retry(
        total=retries,
        connect=retries,
        read=retries,
        backoff_factor=1.0,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET", "HEAD"),
    )
    adapter = HTTPAdapter(max_retries=retry_strategy)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def _resolve_rfb_latest_folder(session: requests.Session, base_url: str) -> str:
    """Probe the RFB server and return the latest YYYY-MM/ folder URL."""
    response = session.get(base_url, timeout=(PROBE_TIMEOUT, PROBE_TIMEOUT))
    response.raise_for_status()

    folders = re.findall(r'href="(\d{4}-\d{2}/)"', response.text)
    if not folders:
        raise ValueError(f"No monthly folders found at {base_url}")

    latest_folder = sorted(folders)[-1]
    return f"{base_url.rstrip('/')}/{latest_folder}"


def _download_stream(
    session: requests.Session,
    url: str,
    destination: Path,
) -> Path:
    """Download a remote file via streaming to keep memory usage low."""
    with session.get(
        url,
        stream=True,
        timeout=(CONNECT_TIMEOUT, READ_TIMEOUT),
    ) as response:
        response.raise_for_status()
        with open(destination, "wb") as file_handle:
            for chunk in response.iter_content(chunk_size=CHUNK_SIZE):
                if chunk:
                    file_handle.write(chunk)
    return destination


def _extract_zip_to_csv(zip_path: Path, output_csv: Path) -> Path:
    """Extract the first member inside a ZIP archive to a target CSV path."""
    with zipfile.ZipFile(zip_path, "r") as archive:
        member_name = archive.namelist()[0]
        with archive.open(member_name) as source, open(
            output_csv, "wb"
        ) as target:
            while True:
                buffer = source.read(CHUNK_SIZE)
                if not buffer:
                    break
                target.write(buffer)
    return output_csv


def extract_from_rfb(max_parts: int = 10) -> dict[str, list[Path]]:
    """Download and extract official ZIP/CSV shards from RFB."""
    session = build_http_session()
    folder_url = _resolve_rfb_latest_folder(session, RFB_BASE_URL)
    print(f"Using official RFB source: {folder_url}")

    local_files: dict[str, list[Path]] = {
        "establishments": [],
        "companies": [],
        "partners": [],
    }

    for prefix in DATASET_PREFIXES:
        key = PREFIX_TO_KEY[prefix]
        for part in range(max_parts):
            zip_name = f"{prefix}{part}.zip"
            zip_path = EXTRACT_DIR / zip_name
            csv_path = EXTRACT_DIR / f"raw_{key}_{part}.csv"

            if not csv_path.exists():
                file_url = f"{folder_url}{zip_name}"
                print(f"Downloading {file_url}...")
                _download_stream(session, file_url, zip_path)
                _extract_zip_to_csv(zip_path, csv_path)
                zip_path.unlink(missing_ok=True)
            else:
                print(f"Using cached CSV file: {csv_path}")

            local_files[key].append(csv_path)

    return local_files


def list_hf_parquet_files(repo_id: str) -> dict[str, list[str]]:
    """List Parquet shards in a Hugging Face dataset grouped by entity."""
    api = HfApi()
    repo_files = api.list_repo_files(repo_id=repo_id, repo_type="dataset")
    parquet_files = sorted(
        path for path in repo_files if path.lower().endswith(".parquet")
    )

    grouped: dict[str, list[str]] = {key: [] for key in HF_DATASET_MATCHERS}
    for file_path in parquet_files:
        lower_path = file_path.lower()
        # Exclude auxiliary domain tables such as qualificacoes_socios/
        if "qualificac" in lower_path:
            continue

        for key, prefixes in HF_DATASET_MATCHERS.items():
            if any(lower_path.startswith(prefix) for prefix in prefixes):
                grouped[key].append(file_path)
                break

    return grouped


def extract_from_huggingface(
    repo_id: str = HF_REPO_ID,
    max_parts: int = 10,
) -> dict[str, list[Path]]:
    """Download Parquet shards from Hugging Face into data/extract/."""
    grouped_remote = list_hf_parquet_files(repo_id=repo_id)
    local_files: dict[str, list[Path]] = {
        "establishments": [],
        "companies": [],
        "partners": [],
    }

    for key, remote_paths in grouped_remote.items():
        if not remote_paths:
            print(f"[WARN] No Parquet shards matched for dataset '{key}'.")
            continue

        for remote_path in remote_paths[:max_parts]:
            local_target = EXTRACT_DIR / remote_path
            if not local_target.exists():
                print(f"Downloading {remote_path} from {repo_id}...")
                downloaded = hf_hub_download(
                    repo_id=repo_id,
                    repo_type="dataset",
                    filename=remote_path,
                    local_dir=str(EXTRACT_DIR),
                )
                local_files[key].append(Path(downloaded))
            else:
                print(f"Using cached Parquet file: {local_target}")
                local_files[key].append(local_target)

    return local_files


def run_extract(
    repo_id: str = HF_REPO_ID,
    max_parts: int = 10,
) -> dict[str, list[Path]]:
    """Try official RFB source first, falling back to Hugging Face Parquet.

    Args:
        repo_id: Hugging Face dataset repository ID for fallback.
        max_parts: Maximum number of shards per dataset.

    Returns:
        Dictionary mapping dataset keys to local CSV or Parquet file paths.
    """
    ensure_directories()

    try:
        print(f"Attempting primary source (RFB): {RFB_BASE_URL}")
        return extract_from_rfb(max_parts=max_parts)
    except requests.RequestException as exc:
        print(f"[WARN] RFB source unreachable: {exc}")
        print(f"Falling back to Hugging Face dataset: {repo_id}")
        return extract_from_huggingface(repo_id=repo_id, max_parts=max_parts)