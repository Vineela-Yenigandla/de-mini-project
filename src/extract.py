# src/extract.py
import requests
import logging
import os
from pathlib import Path

logger = logging.getLogger(__name__)

DATA_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet"
RAW_DIR  = Path("data/raw")

def download_taxi_data(url: str = DATA_URL, force: bool = False) -> Path:
    
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    filename = url.split("/")[-1]
    filepath = RAW_DIR / filename

    if filepath.exists() and not force:
        logger.info(f"File already exists: {filepath}. Skipping download.")
        return filepath

    logger.info(f"Downloading: {url}")
    try:
        response = requests.get(url, stream=True, timeout=60)
        response.raise_for_status()

        total = int(response.headers.get("content-length", 0))
        downloaded = 0

        with open(filepath, "wb") as f:
            for chunk in response.iter_content(chunk_size=8192):
                f.write(chunk)
                downloaded += len(chunk)

        logger.info(f"Downloaded {downloaded / 1024 / 1024:.1f} MB → {filepath}")
        return filepath

    except requests.exceptions.RequestException as e:
        logger.error(f"Download failed: {e}")
        raise

def get_raw_data_path() -> Path:
    files = list(RAW_DIR.glob("*.parquet")) + list(RAW_DIR.glob("*.csv"))
    if not files:
        raise FileNotFoundError(f"No data files found in {RAW_DIR}")
    return files[0]

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s — %(levelname)s — %(message)s")
    path = download_taxi_data()
    print(f"Data available at: {path}")