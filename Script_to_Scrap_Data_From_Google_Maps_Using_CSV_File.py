"""
enrich_restaurants.py

Reads your scraped restaurant data (tab or comma separated, columns:
NAME, PRICE, CUSINE_CATEGORY, CITY, REGION, URL, PAGE NO, CUSINE TYPE, TIMING,
RATING_TYPE, RATING, VOTES) and produces rows in the target schema:

    address, addressObj/country, addressObj/postalcode, addressObj/state,
    cuisine, description, DietaryRestrictions, Dishes, Features, latitude,
    longitude, localAddress, Meal Type, numberOfReviews, phone,
    rankingDenominator, rankingPosition, rating, rawRanking, budget_for_two,
    matched_restaurant, match_score, restaurant_id

No Google Places API key is used. Instead:

  1. We open a real (headless) browser with Playwright and navigate to
     Google Maps' search URL built from NAME, REGION, CITY -- comma
     separated, exactly like typing:
         Hitchki, First International Financial Centre-- Bandra Kurla Complex, Mumbai
     into the Maps search bar. Google Maps resolves a specific-enough query
     to a single place CLIENT-SIDE (via JavaScript), then rewrites the URL
     to include /@<lat>,<lon>,<zoom>z. A plain requests.get() can't see this
     because it never executes that JavaScript -- it just gets served the
     empty Maps app shell and the URL never changes. Playwright actually
     runs the page like a browser would, so we can wait for that URL change
     and then regex the coordinates out of it.

  2. Once we have lat/lon, we reverse-geocode with Photon
     (https://photon.komoot.io), a free, keyless, open-source OSM geocoder
     run by komoot. No signup, no API key -- their policy is just "keep it
     reasonable," which in practice means self-throttling to about 1
     request/sec (handled below). This is a small shared community server
     with no uptime guarantee, so occasional empty results under load are
     expected -- not a bug to keep chasing. The public Nominatim server
     (nominatim.openstreetmap.org) is NOT used -- it actively blocks
     bulk/scripted use with a 403.

Dependencies:
    pip install pandas requests playwright
    playwright install chromium      <- one-time browser download, required

HOW TO RUN:
  1. Edit INPUT_FILE and OUTPUT_FOLDER below to point at your files.
  2. Just run:   python enrich_restaurants.py
     (You can still override both by passing them as command-line args:
      python enrich_restaurants.py path/to/input.csv path/to/output_folder)

IMPORTANT FOR LARGE FILES (e.g. 15,000 rows):
  - Each row now involves a real browser page load (Maps app is heavy JS),
    typically 3-8 seconds, plus the Nominatim rate-limit delay. Budget
    roughly 5-10 seconds/row -- for 15,000 rows that's 20-40+ HOURS of
    runtime. Test on a small slice first with TEST_LIMIT below, and
    seriously consider whether the official Google Places API (paid, but
    fast, reliable, and ToS-compliant) is worth it at this volume -- this
    script is meant for smaller batches or as a stopgap.
  - Google may show a cookie/consent dialog on first load in some regions;
    the script tries to click through it automatically. It may also
    temporarily rate-limit or CAPTCHA-gate an IP that hammers Maps search
    for hours -- there's no way to guarantee against this since it's not
    an official API.
  - Not every query resolves to a single specific place -- vague or
    generic names can leave Maps on a multi-result list view with no
    /@lat,lon in the URL. Those rows are recorded with blank
    latitude/longitude and match_score 0 rather than a guess.
  - To protect against losing hours of work, the script checkpoints: it
    writes results incrementally to the output CSV and keeps a small
    progress-tracking file next to it. If it stops (crash, block, you
    hitting Ctrl+C), just run it again -- already-completed rows are
    skipped automatically.

NOTES ON FIELDS THAT CAN'T BE HONESTLY DERIVED:
  - description, DietaryRestrictions, Dishes, Features, phone: nothing in
    the source columns maps to these. Left blank. They'd require scraping
    each restaurant's own Zomato page (the URL column) individually.
  - rawRanking: TripAdvisor-internal weighted score, no public formula --
    left blank rather than fabricated.
  - rankingPosition / rankingDenominator: best-effort proxy -- rank by
    RATING across the whole file, descending. NOT TripAdvisor/Zomato's
    actual internal ranking methodology -- treat as approximate.
  - match_score: heuristic confidence (0/60/100), not an API-provided score.
"""

import os
import re
import sys
import time
import random
import unicodedata
from urllib.parse import quote

import requests
import pandas as pd
from playwright.sync_api import sync_playwright, TimeoutError as PlaywrightTimeoutError

# ---------------------------------------------------------------------------
# >>> EDIT THESE TWO PATHS <<<
# ---------------------------------------------------------------------------

INPUT_FILE = r"C:/Users/PRABHUJYOT BHATT/Documents/Imp_Docs_For_Fitinyour/Restaurants/Mumbai/Zomato_Mumbai_Dataset_arranged.csv"
OUTPUT_FOLDER = r"C:/Users/PRABHUJYOT BHATT/Documents/Imp_Docs_For_Fitinyour/Restaurants/Mumbai"

# If every row in your file is a Mumbai restaurant, force it here so the
# search query always ends in "..., Mumbai" regardless of what's in the
# CITY column (typos, blanks, inconsistent casing, etc. all get bypassed).
# Set to None to fall back to whatever is in the CITY column per row.
FORCE_CITY = "Mumbai"

# Set to a small number (e.g. 20) to test before running all rows.
TEST_LIMIT = None

# Set False to watch the browser work (useful for debugging why a query
# isn't resolving). Keep True for real runs -- much faster, no visible window.
HEADLESS = True

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

# No API key needed. We use Photon (komoot's open-source OSM geocoder,
# https://photon.komoot.io) for reverse geocoding. It's free and keyless,
# but it's a shared community server -- their policy is just "keep it
# reasonable," which in practice means self-throttling to about 1 request/
# sec (GEOCODE_DELAY below). This is NOT the same server as before
# (nominatim.openstreetmap.org), which actively blocks bulk/scripted use
# with a 403 -- that's what you were hitting.
#
# Heads up: because it's a small shared free server with no guaranteed
# uptime, some rows may still come back empty if it's slow/overloaded --
# that's a "try again later" situation, not a bug to keep chasing.
HEADERS_PHOTON = {
    "User-Agent": "restaurant-data-enrichment/1.0 (personal project, non-commercial)"
}

# How many times to retry a reverse-geocode call if it's rejected or
# errors out before giving up on that row.
GEOCODE_MAX_RETRIES = 3
GEOCODE_RETRY_BACKOFF = 2.0  # seconds, doubles each retry

GOOGLE_SEARCH_URL = "https://www.google.com/maps/search/?api=1&query={query}"
PHOTON_REVERSE_URL = "https://photon.komoot.io/reverse"

PAGE_NAV_TIMEOUT_MS = 20000        # initial page load timeout
URL_RESOLVE_TIMEOUT_MS = 12000     # how long to wait for the /@lat,lon redirect
BETWEEN_ROWS_DELAY_RANGE = (1.0, 2.0)   # extra politeness delay between rows
GEOCODE_DELAY = 1.1                 # keep to ~1 req/sec out of fairness to the shared free server

CHECKPOINT_EVERY = 10              # flush progress to disk every N rows

COORD_RE = re.compile(r"/@(-?\d+\.\d+),(-?\d+\.\d+)")
COORD_IN_URL_RE = re.compile(r"/@-?\d+\.\d+,-?\d+\.\d+")

CONSENT_BUTTON_TEXT_RE = re.compile(r"accept all|i agree|agree", re.I)

OUTPUT_COLUMNS = [
    "address", "addressObj/country", "addressObj/postalcode", "addressObj/state",
    "cuisine", "description", "DietaryRestrictions", "Dishes", "Features",
    "latitude", "longitude", "localAddress", "Meal Type", "numberOfReviews",
    "phone", "rankingDenominator", "rankingPosition", "rating", "rawRanking",
    "budget_for_two", "matched_restaurant", "match_score", "restaurant_id",
]


# ---------------------------------------------------------------------------
# Input reading -- auto-detect tab vs comma separated
# ---------------------------------------------------------------------------

def read_input(path: str) -> pd.DataFrame:
    with open(path, "r", encoding="utf-8-sig") as f:
        first_line = f.readline()

    sep = "\t" if "\t" in first_line else ","
    df = pd.read_csv(path, sep=sep, engine="python")
    df.columns = [c.strip().upper() for c in df.columns]
    return df


# ---------------------------------------------------------------------------
# Query building -- mirrors what you type into the Google Maps search bar
# ---------------------------------------------------------------------------

def build_query(name: str, region: str, city: str) -> str:
    """
    Builds "Name, Region, City" -- comma-separated, same as typing it
    directly into the Google Maps search bar (e.g. "Hitchki, First
    International Financial Centre-- Bandra Kurla Complex, Mumbai").
    Blank parts (missing region, etc.) are dropped rather than leaving
    stray ", ," in the query.
    """
    parts = [p.strip() for p in (name, region, city) if p and str(p).strip()]
    return ", ".join(parts)


# ---------------------------------------------------------------------------
# Step 1: Google Maps (real browser) -> lat/lon
# ---------------------------------------------------------------------------

def get_coords_from_google_maps(page, query: str):
    """
    Navigates a real headless browser page to the Maps search URL and waits
    for Google's client-side JS to resolve the query and rewrite the URL to
    include /@<lat>,<lon>. Returns (lat, lon) or (None, None) if it never
    resolves to a single place.
    """
    url = GOOGLE_SEARCH_URL.format(query=quote(query))

    try:
        page.goto(url, wait_until="domcontentloaded", timeout=PAGE_NAV_TIMEOUT_MS)
    except PlaywrightTimeoutError:
        print(f"  [!] page load timed out for '{query}'")
        return None, None

    # Some regions show a cookie/consent interstitial on first load -- click through it.
    try:
        page.get_by_role("button", name=CONSENT_BUTTON_TEXT_RE).click(timeout=2500)
    except Exception:
        pass  # no consent dialog shown -- fine

    # Wait for Maps to finish resolving and rewrite the URL with coordinates.
    try:
        page.wait_for_url(COORD_IN_URL_RE, timeout=URL_RESOLVE_TIMEOUT_MS)
    except PlaywrightTimeoutError:
        pass  # may have landed on a multi-result list instead -- checked below

    final_url = page.url
    match = COORD_RE.search(final_url)
    if not match:
        print(f"  [!] no single-place match for '{query}' -> {final_url}")
        return None, None

    return float(match.group(1)), float(match.group(2))


# ---------------------------------------------------------------------------
# Step 2: lat/lon -> structured address via Photon (keyless) reverse geocoding
# ---------------------------------------------------------------------------

def reverse_geocode(lat: float, lon: float, session: requests.Session):
    """
    Reverse-geocodes via Photon (https://photon.komoot.io), a free keyless
    OSM geocoder. Response is GeoJSON, not Nominatim's flat address object,
    so we build a display address from whatever fields Photon returns.
    Retries on transient failures and prints the actual HTTP status/body on
    failure so problems are diagnosable instead of silently returning None.
    """
    params = {"lat": lat, "lon": lon}

    for attempt in range(1, GEOCODE_MAX_RETRIES + 1):
        try:
            resp = session.get(PHOTON_REVERSE_URL, params=params, headers=HEADERS_PHOTON, timeout=15)
        except requests.RequestException as e:
            print(f"  [!] reverse geocode network error for ({lat},{lon}), attempt {attempt}: {e}")
            time.sleep(GEOCODE_RETRY_BACKOFF * attempt)
            continue

        if resp.status_code == 429:
            print(f"  [!] reverse geocode rate-limited for ({lat},{lon}), attempt {attempt} -- backing off")
            time.sleep(GEOCODE_RETRY_BACKOFF * attempt * 2)
            continue

        if resp.status_code != 200:
            print(f"  [!] reverse geocode HTTP {resp.status_code} for ({lat},{lon}): {resp.text[:200]!r}")
            time.sleep(GEOCODE_RETRY_BACKOFF * attempt)
            continue

        try:
            data = resp.json()
        except ValueError as e:
            print(f"  [!] reverse geocode returned non-JSON for ({lat},{lon}): {e}")
            return None

        features = data.get("features") or []
        if not features:
            print(f"  [!] reverse geocode found no match for ({lat},{lon})")
            return None

        props = features[0].get("properties", {})
        address_parts = [
            props.get("housenumber"),
            props.get("street"),
            props.get("district"),
            props.get("city") or props.get("locality"),
            props.get("state"),
            props.get("postcode"),
            props.get("country"),
        ]
        return {
            "address": ", ".join(p for p in address_parts if p),
            "country": props.get("country"),
            "state": props.get("state"),
            "postalcode": props.get("postcode"),
        }

    print(f"  [!] reverse geocode gave up for ({lat},{lon}) after {GEOCODE_MAX_RETRIES} attempts")
    return None


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def slugify(text: str) -> str:
    text = unicodedata.normalize("NFKD", str(text)).encode("ascii", "ignore").decode()
    text = re.sub(r"[^a-zA-Z0-9]+", "_", text).strip("_").lower()
    return text


def make_restaurant_id(name: str, lat, lon) -> str:
    base = slugify(name)
    if lat is not None and lon is not None:
        return f"{base}_{lat}_{lon}"
    return base


def format_budget(value) -> str:
    try:
        return f"{int(float(value)):,}"
    except (ValueError, TypeError):
        return value


def load_progress(progress_path: str) -> set:
    """Returns the set of source URLs already processed in a prior run."""
    if not os.path.exists(progress_path):
        return set()
    with open(progress_path, "r", encoding="utf-8") as f:
        return set(line.strip() for line in f if line.strip())


def append_progress(progress_path: str, url: str):
    with open(progress_path, "a", encoding="utf-8") as f:
        f.write(f"{url}\n")


# ---------------------------------------------------------------------------
# Main pipeline
# ---------------------------------------------------------------------------

def enrich(input_path: str, output_folder: str, limit: int = None):
    os.makedirs(output_folder, exist_ok=True)
    output_csv = os.path.join(output_folder, "enriched_output.csv")
    progress_path = os.path.join(output_folder, "_progress.txt")

    df = read_input(input_path)

    required = [
        "NAME", "PRICE", "CUSINE_CATEGORY", "CITY", "REGION", "URL",
        "CUSINE TYPE", "TIMING", "RATING_TYPE", "RATING", "VOTES",
    ]
    missing = [c for c in required if c not in df.columns]
    if missing:
        raise ValueError(f"Input file is missing expected columns: {missing}")

    if limit:
        df = df.head(limit)

    done_urls = load_progress(progress_path)
    if done_urls:
        print(f"Resuming: {len(done_urls)} rows already completed in a prior run, will skip those.")

    file_exists = os.path.exists(output_csv)
    http_session = requests.Session()
    total = len(df)
    processed_this_run = 0

    with sync_playwright() as pw:
        browser = pw.chromium.launch(headless=HEADLESS)
        context = browser.new_context(
            user_agent=(
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
            )
        )
        page = context.new_page()

        try:
            for i, row in df.iterrows():
                url = str(row.get("URL", "")).strip()
                name = str(row["NAME"]).strip()

                if url and url in done_urls:
                    continue  # already done in a previous run

                region = str(row["REGION"]).strip() if pd.notna(row["REGION"]) else ""
                city = FORCE_CITY if FORCE_CITY else (str(row["CITY"]).strip() if pd.notna(row["CITY"]) else "")

                query = build_query(name, region, city)
                print(f"[{i+1}/{total}] {query}")

                lat, lon = get_coords_from_google_maps(page, query)
                time.sleep(random.uniform(*BETWEEN_ROWS_DELAY_RANGE))

                geo = None
                if lat is not None and lon is not None:
                    geo = reverse_geocode(lat, lon, http_session)
                    time.sleep(GEOCODE_DELAY)

                matched = lat is not None and geo is not None
                if matched:
                    match_score = 100 if (geo.get("country") and geo.get("state")) else 60
                else:
                    match_score = 0

                record = {
                    "address": geo["address"] if geo else None,
                    "addressObj/country": geo["country"] if geo else None,
                    "addressObj/postalcode": geo["postalcode"] if geo else None,
                    "addressObj/state": geo["state"] if geo else None,
                    "cuisine": row.get("CUSINE_CATEGORY"),
                    "description": None,
                    "DietaryRestrictions": None,
                    "Dishes": None,
                    "Features": None,
                    "latitude": lat,
                    "longitude": lon,
                    "localAddress": region,
                    "Meal Type": row.get("CUSINE TYPE"),
                    "numberOfReviews": row.get("VOTES"),
                    "phone": None,
                    "rankingDenominator": None,
                    "rankingPosition": None,
                    "rating": row.get("RATING"),
                    "rawRanking": None,
                    "budget_for_two": format_budget(row.get("PRICE")),
                    "matched_restaurant": matched,
                    "match_score": match_score,
                    "restaurant_id": make_restaurant_id(name, lat, lon),
                }

                # Append this single row straight to the output CSV (checkpointing).
                row_df = pd.DataFrame([record])[OUTPUT_COLUMNS]
                row_df.to_csv(output_csv, mode="a", header=not file_exists, index=False)
                file_exists = True

                if url:
                    append_progress(progress_path, url)

                processed_this_run += 1
                if processed_this_run % CHECKPOINT_EVERY == 0:
                    print(f"  -- checkpoint: {processed_this_run} rows written this run --")
        finally:
            context.close()
            browser.close()

    print(f"\nDone. {processed_this_run} new rows processed this run.")
    print(f"Full results are in: {output_csv}")
    print("Note: rankingPosition/rankingDenominator (rank-by-rating) "
          "need to be computed as a final pass over the whole file -- run "
          "the companion step below if you want those filled in.")


def add_ranking_columns(output_folder: str):
    """
    Optional final pass: fills rankingPosition/rankingDenominator by ranking
    rows by 'rating' across the WHOLE file, descending. Run this after
    enrich() completes fully.
    """
    output_csv = os.path.join(output_folder, "enriched_output.csv")
    df = pd.read_csv(output_csv)
    df["rating"] = pd.to_numeric(df["rating"], errors="coerce")
    df["rankingDenominator"] = len(df)
    df["rankingPosition"] = df["rating"].rank(method="first", ascending=False).astype("Int64")
    df.to_csv(output_csv, index=False)
    print(f"Ranking columns updated in {output_csv}")


if __name__ == "__main__":
    # Command-line args (optional) override the hardcoded paths above.
    input_path = sys.argv[1] if len(sys.argv) > 1 else INPUT_FILE
    output_folder = sys.argv[2] if len(sys.argv) > 2 else OUTPUT_FOLDER
    row_limit = int(sys.argv[3]) if len(sys.argv) > 3 else TEST_LIMIT

    enrich(input_path, output_folder, limit=row_limit)
    add_ranking_columns(output_folder)