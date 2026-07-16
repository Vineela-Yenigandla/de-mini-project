# src/extract.py
import requests
import logging
import time
import os
from dotenv import load_dotenv

load_dotenv()

logger = logging.getLogger(__name__)
BASE_URL = os.getenv("API_BASE_URL", "https://jsonplaceholder.typicode.com")

def fetch_with_retry(url: str, max_retries: int = 3) -> dict:
    for attempt in range(max_retries):
        try:
            response = requests.get(url, timeout=10)
            response.raise_for_status()
            return response.json()
        except requests.exceptions.RequestException as e:
            wait = 2 ** attempt
            logger.warning(f"Attempt {attempt+1} failed: {e}. Retrying in {wait}s")
            if attempt < max_retries - 1:
                time.sleep(wait)
            else:
                logger.error(f"All {max_retries} attempts failed for {url}")
                raise

def extract_users() -> list:
    logger.info("Extracting users...")
    users = fetch_with_retry(f"{BASE_URL}/users")
    logger.info(f"Extracted {len(users)} users")
    return users

def extract_posts() -> list:
    logger.info("Extracting posts...")
    posts = fetch_with_retry(f"{BASE_URL}/posts")
    logger.info(f"Extracted {len(posts)} posts")
    return posts

if __name__ == "__main__":
    users = extract_users()
    posts = extract_posts()
    print(f"Users: {len(users)}, Posts: {len(posts)}")



