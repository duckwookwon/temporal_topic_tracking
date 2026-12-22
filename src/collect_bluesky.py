"""Save Bluesky Discover observations to one CSV per run, grouped by UTC date."""

import argparse
import json
import logging
import os
import time
from datetime import datetime, timezone
from http.client import IncompleteRead
from pathlib import Path
from tempfile import NamedTemporaryFile
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import pandas as pd


API_URL = "https://public.api.bsky.app/xrpc/app.bsky.feed.getFeed"
DISCOVER = "at://did:plc:z72i7hdynmk6r22z27h6tvur/app.bsky.feed.generator/whats-hot"
ACCEPT_LANGUAGE = "en"
ROOT = Path(__file__).resolve().parent
RAW_DIR = ROOT / "data" / "raw"
LOG_FILE = ROOT / "logs" / "collect_bluesky.log"
RUN_FORMAT = "%Y%m%dT%H%M%SZ"
RETRY_DELAYS = (5, 10, 20)
COLUMNS = [
    "post_id", "author_id", "text", "created_at", "collected_at",
    "like_count", "repost_count", "reply_count", "quote_count",
    "languages", "feed_position", "run_id",
]


def request_page(params):
    url = f"{API_URL}?{urlencode(params)}"
    request = Request(url, headers={"Accept-Language": ACCEPT_LANGUAGE})
    for attempt in range(len(RETRY_DELAYS) + 1):
        try:
            with urlopen(request, timeout=20) as response:
                data = json.load(response)
            if not isinstance(data, dict) or not isinstance(data.get("feed"), list):
                raise ValueError("Expected a list in the Bluesky feed response")
            return data
        except (URLError, TimeoutError, ConnectionError, IncompleteRead, ValueError) as error:
            if attempt == len(RETRY_DELAYS):
                raise
            delay = RETRY_DELAYS[attempt]
            if isinstance(error, HTTPError):
                if error.code not in (408, 429, 500, 502, 503, 504):
                    raise
                retry_after = (error.headers or {}).get("Retry-After", "")
                if retry_after.isdigit():
                    delay = max(delay, int(retry_after))
            logging.warning("Request failed (%s). Retrying in %s seconds.", error, delay)
            time.sleep(delay)


def download_feed(limit=100, pages=1):
    """Collect up to the requested number of pages in feed order."""
    params = {"feed": DISCOVER, "limit": limit}
    feed = []
    seen_cursors = set()
    for page in range(1, pages + 1):
        data = request_page(params)
        collected_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
        for item in data["feed"]:
            feed.append({**item, "collected_at": collected_at})

        logging.info("Page %d returned %d items.", page, len(data["feed"]))
        cursor = data.get("cursor")
        if not cursor or not data["feed"]:
            break
        if cursor in seen_cursors:
            logging.warning("Repeated cursor. Stopping pagination.")
            break
        seen_cursors.add(cursor)
        params["cursor"] = cursor
    return feed


def extract_posts(feed, run_id=None):
    """Keep every feed position, including repeated posts and empty text."""
    now = datetime.now(timezone.utc)
    if run_id is None:
        run_id = now.strftime(RUN_FORMAT)
    rows = []
    for position, item in enumerate(feed, start=1):
        post = item["post"]
        record = post["record"]
        languages = record.get("langs")
        rows.append({
            "post_id": post["uri"],
            "author_id": post.get("author", {}).get("did"),
            "text": record.get("text", ""),
            "created_at": record.get("createdAt"),
            "collected_at": item.get("collected_at", now.isoformat(timespec="seconds")),
            "like_count": post.get("likeCount"),
            "repost_count": post.get("repostCount"),
            "reply_count": post.get("replyCount"),
            "quote_count": post.get("quoteCount"),
            "languages": json.dumps(languages) if languages is not None else None,
            "feed_position": position,
            "run_id": run_id,
        })
    # Keep missing counts blank and preserve integer zeros.
    return pd.DataFrame(rows, columns=COLUMNS, dtype=object)


def save_posts(posts, path):
    """Publish a complete CSV without overwriting another run."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = NamedTemporaryFile(dir=path.parent, suffix=".tmp", delete=False)
    try:
        temp.close()
        posts.to_csv(temp.name, index=False, encoding="utf-8-sig")
        # Linking creates the final name only if it does not already exist.
        os.link(temp.name, path)
    finally:
        Path(temp.name).unlink(missing_ok=True)
    return len(posts)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pages", type=int, default=1, help="Maximum pages per run (default: 1)")
    parser.add_argument("--run-id", help="UTC run ID for a retry, e.g. 20261222T153000Z")
    args = parser.parse_args()
    if args.pages < 1:
        parser.error("--pages must be positive")

    run_id = args.run_id or datetime.now(timezone.utc).strftime(RUN_FORMAT)
    try:
        start = datetime.strptime(run_id, RUN_FORMAT)
        if start.strftime(RUN_FORMAT) != run_id:
            raise ValueError("Invalid run ID")
    except ValueError:
        parser.error("--run-id must have the form YYYYMMDDTHHMMSSZ")
    path = RAW_DIR / start.strftime("%Y-%m-%d") / f"{run_id}.csv"

    LOG_FILE.parent.mkdir(parents=True, exist_ok=True)
    logging.Formatter.converter = time.gmtime
    logging.basicConfig(
        level=logging.INFO,
        format=f"%(asctime)sZ %(levelname)s [{run_id}] %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
        handlers=[logging.FileHandler(LOG_FILE, encoding="utf-8"), logging.StreamHandler()],
    )
    if path.exists():
        logging.info("Run already saved. Skipping %s", path)
        return

    try:
        logging.info("Starting Discover collection. Feed=%s Accept-Language=%s Pages=%d",
                     DISCOVER, ACCEPT_LANGUAGE, args.pages)
        feed = download_feed(pages=args.pages)
        posts = extract_posts(feed, run_id)
        total = save_posts(posts, path)
        logging.info("Saved %d observations (%d unique posts) to %s",
                     total, posts["post_id"].nunique(), path)
    except FileExistsError:
        if not path.exists():
            raise
        logging.info("A concurrent run already saved %s", path)
    except Exception:
        logging.exception("Collection failed.")
        raise SystemExit(1)


if __name__ == "__main__":
    main()
