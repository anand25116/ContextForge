"""Fetch the Olist dataset from Kaggle without ever committing it to git.

Two ways in:
  1. Kaggle API: set KAGGLE_USERNAME and KAGGLE_KEY (or have ~/.kaggle/kaggle.json) and run
     `contextforge download-olist`.
  2. Manual: download the zip from the Kaggle page in a browser and run
     `contextforge download-olist --zip path/to/archive.zip`.

Either way the CSVs end up in data/raw/olist/, which is git-ignored.
"""

from __future__ import annotations

import base64
import json
import os
import shutil
import tempfile
import urllib.request
import zipfile
from pathlib import Path

from contextforge.ingest.olist_files import OLIST_TABLES, OlistFilesError, validate_olist_dir

KAGGLE_DATASET = "olistbr/brazilian-ecommerce"
KAGGLE_DOWNLOAD_URL = f"https://www.kaggle.com/api/v1/datasets/download/{KAGGLE_DATASET}"
EXPECTED_FILES = frozenset(spec.filename for spec in OLIST_TABLES)


class KaggleCredentialsError(Exception):
    pass


def kaggle_credentials() -> tuple[str, str]:
    user, key = os.environ.get("KAGGLE_USERNAME"), os.environ.get("KAGGLE_KEY")
    if user and key:
        return user, key
    config_dir = Path(os.environ.get("KAGGLE_CONFIG_DIR", Path.home() / ".kaggle"))
    cred_file = config_dir / "kaggle.json"
    if cred_file.is_file():
        data = json.loads(cred_file.read_text(encoding="utf-8"))
        return str(data["username"]), str(data["key"])
    raise KaggleCredentialsError(
        "No Kaggle credentials found. Create an API token at https://www.kaggle.com/settings "
        "and either export KAGGLE_USERNAME/KAGGLE_KEY or save it as ~/.kaggle/kaggle.json. "
        "Alternatively download the zip in your browser and pass --zip."
    )


def download_kaggle_zip(dest: Path) -> Path:
    user, key = kaggle_credentials()
    token = base64.b64encode(f"{user}:{key}".encode()).decode()
    request = urllib.request.Request(  # fixed https URL
        KAGGLE_DOWNLOAD_URL,
        headers={"Authorization": f"Basic {token}", "User-Agent": "contextforge"},
    )
    dest.parent.mkdir(parents=True, exist_ok=True)
    with urllib.request.urlopen(request, timeout=120) as resp, dest.open("wb") as out:  # noqa: S310
        shutil.copyfileobj(resp, out)
    return dest


def extract_olist_zip(zip_path: Path, target_dir: Path) -> list[Path]:
    """Extract only the known Olist CSVs, flattened, so a hostile archive can't write
    outside target_dir (no zip-slip) or drop unexpected files."""
    target_dir.mkdir(parents=True, exist_ok=True)
    written: list[Path] = []
    with zipfile.ZipFile(zip_path) as zf:
        for info in zf.infolist():
            name = Path(info.filename).name
            if info.is_dir() or name not in EXPECTED_FILES:
                continue
            out = target_dir / name
            with zf.open(info) as src, out.open("wb") as dst:
                shutil.copyfileobj(src, dst)
            written.append(out)
    missing = EXPECTED_FILES - {p.name for p in written}
    if missing:
        raise OlistFilesError(f"{zip_path} is missing: {sorted(missing)}")
    return written


def fetch_olist(target_dir: Path, zip_path: Path | None = None) -> dict[str, Path]:
    if zip_path is None:
        with tempfile.TemporaryDirectory() as tmp:
            archive = download_kaggle_zip(Path(tmp) / "olist.zip")
            extract_olist_zip(archive, target_dir)
    else:
        extract_olist_zip(zip_path, target_dir)
    return validate_olist_dir(target_dir)
