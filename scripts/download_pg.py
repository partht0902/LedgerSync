"""
Download and extract portable PostgreSQL binaries over verified HTTPS.
"""

import logging
import os
import zipfile
from urllib.parse import urlparse

import requests

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("download_pg")

PG_DOWNLOAD_URL = "https://get.enterprisedb.com/postgresql/postgresql-16.4-1-windows-x64-binaries.zip"
ZIP_PATH = "pg_bin_v2.zip"
EXTRACT_DIR = "pg_dist"


def validate_https_url(url: str) -> str:
    """Ensure only valid HTTPS URLs with a hostname are accepted."""
    parsed = urlparse(url)
    if parsed.scheme.lower() != "https" or not parsed.netloc:
        raise ValueError(f"Refusing non-HTTPS or malformed download URL: {url}")
    return url


def download_postgres_binaries(
    url: str = PG_DOWNLOAD_URL,
    zip_path: str = ZIP_PATH,
    extract_dir: str = EXTRACT_DIR,
    timeout_seconds: int = 120,
) -> None:
    """Download and extract PostgreSQL binaries with strict HTTPS + TLS verification."""
    safe_url = validate_https_url(url)

    if os.path.exists(zip_path):
        try:
            os.remove(zip_path)
        except OSError as exc:
            logger.warning("Could not remove existing archive %s: %s", zip_path, exc)

    print(f"Downloading PostgreSQL portable binaries from {safe_url}...")
    with requests.get(safe_url, stream=True, timeout=timeout_seconds, verify=True) as resp:
        resp.raise_for_status()
        with open(zip_path, "wb") as out_file:
            for chunk in resp.iter_content(chunk_size=1024 * 1024):
                if chunk:
                    out_file.write(chunk)

    print(f"Downloaded zip size: {os.path.getsize(zip_path)} bytes")
    print("Extracting PostgreSQL binaries...")
    with zipfile.ZipFile(zip_path, "r") as zip_ref:
        zip_ref.extractall(extract_dir)

    print("Extraction complete!")
    postgres_exe = os.path.join(extract_dir, "pgsql", "bin", "postgres.exe")
    print(f"postgres.exe exists: {os.path.exists(postgres_exe)}")


if __name__ == "__main__":
    download_postgres_binaries()
