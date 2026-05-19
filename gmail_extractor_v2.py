"""
Gmail Email Extraction Pipeline
================================
Production-grade incremental email fetcher, cleaner, and exporter.
Designed for Google Colab with minimal setup.

Author  : Senior Python Engineer
Version : 2.0.0

Changelog v2.0.0
─────────────────
• Relevance filtering moved entirely into the Gmail query (no per-email
  metadata API calls).  filter_relevant_messages() removed.
• True incremental sync: last_sync_time stored in SQLite; every run
  automatically adds after:<date> to the query and advances the cursor.
• SQLite writes are Lock-guarded; all writes stay on the main thread —
  worker threads only return cleaned data, never touch the DB.
• Excel export happens once at pipeline end, not after every batch.
• build_gmail_query() is the single source-of-truth for query assembly.
"""

# ── Standard library ────────────────────────────────────────────────────────
import base64
import hashlib
import logging
import os
import re
import sqlite3
import threading          # ← v2: Lock for thread-safe DB writes
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

# ── Third-party ──────────────────────────────────────────────────────────────
import pandas as pd
from bs4 import BeautifulSoup
from google.auth.transport.requests import Request
from google.oauth2.credentials import Credentials
from google_auth_oauthlib.flow import InstalledAppFlow
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError
from tqdm import tqdm

# ╔══════════════════════════════════════════════════════════════════════════╗
# ║  CONFIGURATION                                                           ║
# ╚══════════════════════════════════════════════════════════════════════════╝

SCOPES = ["https://www.googleapis.com/auth/gmail.readonly"]

CONFIG = {
    # ── Paths ────────────────────────────────────────────────────────────────
    "credentials_file": "credentials.json",
    "token_file":       "token.json",
    "db_file":          "pipeline_cache.db",
    "output_csv":       "emails_extracted.csv",
    "output_excel":     "emails_extracted.xlsx",
    "log_file":         "pipeline.log",

    # ── Fetch settings ───────────────────────────────────────────────────────
    "batch_size":       100,   # IDs per API page (max 500)
    "max_workers":      4,     # Threads for cleaning ONLY — never for API/DB
    "api_delay_sec":    0.1,   # 10 req/sec sustained; increase to 0.5 to be safe
    "max_api_retries":  5,

    # ── [v2] Gmail-native keyword filter (goes directly into `q=`) ───────────
    # These become:  subject:(project OR proposal OR ... )
    # Gmail evaluates this server-side — zero extra API calls needed.
    "keep_keywords": [
        "project", "proposal", "website", "seo", "design",
        "development", "invoice", "contract", "budget", "client",
        "deliverable", "milestone", "requirement",
    ],

    # ── [v2] Senders to exclude via Gmail query (-from:) ────────────────────
    # Evaluated server-side. No regex, no metadata API calls.
    "drop_sender_fragments": [
        "no-reply", "noreply", "newsletter", "notifications",
        "mailer-daemon", "donotreply", "unsubscribe", "marketing",
        "mailchimp", "sendgrid", "klaviyo",
    ],

    # ── Signature / footer removal triggers (cleaning pipeline, unchanged) ───
    "signature_triggers": [
        "regards,", "best regards,", "kind regards,", "sincerely,",
        "thanks,", "thank you,", "cheers,", "yours truly,",
        "sent from my iphone", "sent from my samsung", "sent from my android",
        "get outlook for", "confidentiality notice", "disclaimer:",
        "this email and any attachments", "this message is intended",
        "unsubscribe", "view this email in your browser",
    ],
}

# ╔══════════════════════════════════════════════════════════════════════════╗
# ║  LOGGING                                                                 ║
# ╚══════════════════════════════════════════════════════════════════════════╝

def setup_logging(log_file: str) -> logging.Logger:
    """Configure root logger to write to file and stdout simultaneously."""
    logger = logging.getLogger("gmail_pipeline")
    logger.setLevel(logging.INFO)

    fmt = logging.Formatter(
        "[%(asctime)s] %(levelname)-8s %(funcName)-30s %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    # Console handler
    ch = logging.StreamHandler()
    ch.setFormatter(fmt)
    logger.addHandler(ch)

    # File handler
    fh = logging.FileHandler(log_file, encoding="utf-8")
    fh.setFormatter(fmt)
    logger.addHandler(fh)

    return logger


log = setup_logging(CONFIG["log_file"])


# ╔══════════════════════════════════════════════════════════════════════════╗
# ║  SQLITE CACHE                                                            ║
# ╚══════════════════════════════════════════════════════════════════════════╝

class Cache:
    """
    SQLite-backed cache for the pipeline.

    Tables
    ──────
    processed_messages  — message_ids we have already handled
    content_hashes      — SHA-256 of cleaned bodies (content dedup)
    sync_state          — key/value store for pipeline metadata
                          (currently: last_sync_time)

    Thread-safety
    ─────────────
    All writes are guarded by self._lock.
    Design contract: ONLY the main thread calls write methods.
    Worker threads return cleaned records; the main thread does all DB I/O.
    The connection is therefore opened with check_same_thread=True (default)
    to make SQLite enforce this contract and catch violations early.
    """

    def __init__(self, db_path: str):
        # [v2] check_same_thread=True (default) — enforces main-thread-only writes
        self.conn  = sqlite3.connect(db_path)
        self._lock = threading.Lock()   # [v2] guard for all write operations
        self._bootstrap()

    def _bootstrap(self) -> None:
        with self._lock, self.conn:
            self.conn.executescript("""
                CREATE TABLE IF NOT EXISTS processed_messages (
                    message_id   TEXT PRIMARY KEY,
                    processed_at TEXT DEFAULT (datetime('now'))
                );

                CREATE TABLE IF NOT EXISTS content_hashes (
                    body_hash  TEXT PRIMARY KEY,
                    message_id TEXT,
                    seen_at    TEXT DEFAULT (datetime('now'))
                );

                -- [v2] key/value store for pipeline state
                CREATE TABLE IF NOT EXISTS sync_state (
                    key   TEXT PRIMARY KEY,
                    value TEXT
                );
            """)

    # ── processed_messages (reads: no lock needed; writes: locked) ───────────

    def is_processed(self, message_id: str) -> bool:
        cur = self.conn.execute(
            "SELECT 1 FROM processed_messages WHERE message_id = ?",
            (message_id,),
        )
        return cur.fetchone() is not None

    def mark_processed(self, message_id: str) -> None:
        # [v2] Lock ensures main thread exclusivity; called only from main thread
        with self._lock, self.conn:
            self.conn.execute(
                "INSERT OR IGNORE INTO processed_messages (message_id) VALUES (?)",
                (message_id,),
            )

    def mark_processed_bulk(self, message_ids: list[str]) -> None:
        """[v2] Batch-insert many IDs in a single transaction — far fewer round-trips."""
        if not message_ids:
            return
        with self._lock, self.conn:
            self.conn.executemany(
                "INSERT OR IGNORE INTO processed_messages (message_id) VALUES (?)",
                [(mid,) for mid in message_ids],
            )

    def get_all_processed_ids(self) -> set[str]:
        cur = self.conn.execute("SELECT message_id FROM processed_messages")
        return {row[0] for row in cur.fetchall()}

    # ── content_hashes ───────────────────────────────────────────────────────

    def is_duplicate_body(self, body_hash: str) -> bool:
        cur = self.conn.execute(
            "SELECT 1 FROM content_hashes WHERE body_hash = ?",
            (body_hash,),
        )
        return cur.fetchone() is not None

    def register_body_hash(self, body_hash: str, message_id: str) -> None:
        with self._lock, self.conn:
            self.conn.execute(
                "INSERT OR IGNORE INTO content_hashes (body_hash, message_id) VALUES (?, ?)",
                (body_hash, message_id),
            )

    # ── [v2] sync_state ──────────────────────────────────────────────────────

    def get_last_sync_time(self) -> str | None:
        """
        Return the `after:` date string from the last successful run,
        e.g. '2024/03/15', or None if this is the first run.
        """
        cur = self.conn.execute(
            "SELECT value FROM sync_state WHERE key = 'last_sync_time'",
        )
        row = cur.fetchone()
        return row[0] if row else None

    def set_last_sync_time(self, date_str: str) -> None:
        """
        Persist the sync cursor.  Called ONLY after a fully successful run
        so an interrupted run doesn't advance the cursor prematurely.
        """
        with self._lock, self.conn:
            self.conn.execute(
                "INSERT OR REPLACE INTO sync_state (key, value) VALUES ('last_sync_time', ?)",
                (date_str,),
            )
        log.info("Sync cursor advanced to %s", date_str)

    # ── lifecycle ────────────────────────────────────────────────────────────

    def close(self) -> None:
        self.conn.close()


# ╔══════════════════════════════════════════════════════════════════════════╗
# ║  AUTHENTICATION                                                          ║
# ╚══════════════════════════════════════════════════════════════════════════╝

def authenticate(credentials_file: str, token_file: str):
    """
    OAuth2 — fully manual console flow. Zero browser dependency.

    How it works (first run only)
    ──────────────────────────────
    1. Builds the Google authorisation URL locally from credentials.json.
    2. Prints it to the Colab / terminal output.
    3. You copy-paste it into any browser on any device.
    4. Google redirects to a page showing a single authorisation code.
    5. You paste that code into the Colab input prompt.
    6. Tokens are exchanged entirely via HTTPS — no local server needed.
    7. token.json is saved; every future run is fully silent.

    Why manual instead of run_console() / run_local_server()
    ─────────────────────────────────────────────────────────
    run_local_server() — requires a browser on the same machine.
    run_console()      — deprecated in google-auth-oauthlib >= 1.x,
                         may still trigger webbrowser.open() internally.
    This implementation uses only the underlying google-auth primitives
    (AuthorizedSession + fetch_token) so it works in any environment.

    Returns
    ───────
    googleapiclient.discovery.Resource  — authenticated Gmail service
    """
    import json as _json
    from google_auth_oauthlib.flow import Flow

    creds = None

    # ── Reuse or refresh existing token ──────────────────────────────────────
    if os.path.exists(token_file):
        creds = Credentials.from_authorized_user_file(token_file, SCOPES)

    if creds and creds.valid:
        log.info("Using cached token from %s", token_file)

    elif creds and creds.expired and creds.refresh_token:
        log.info("Refreshing expired token …")
        creds.refresh(Request())
        with open(token_file, "w") as f:
            f.write(creds.to_json())
        log.info("Token refreshed and saved.")

    else:
        # ── First-time / missing token: fully manual console flow ─────────────
        log.info("No valid token found — starting manual console auth flow …")

        # Build flow with OOB redirect (out-of-band = no local server needed)
        flow = Flow.from_client_secrets_file(
            credentials_file,
            scopes=SCOPES,
            redirect_uri="urn:ietf:wg:oauth:2.0:oob",   # OOB: code shown on page
        )

        auth_url, _ = flow.authorization_url(
            access_type="offline",          # get refresh_token for future silent runs
            prompt="consent",               # force consent so refresh_token is issued
            include_granted_scopes="true",
        )

        # ── Print instructions to Colab output ────────────────────────────────
        print("\n" + "═" * 68)
        print("  GMAIL — ONE-TIME AUTHORISATION")
        print("═" * 68)
        print("  Step 1. Copy the URL below and open it in any browser.")
        print("  Step 2. Choose the Gmail account to connect.")
        print("  Step 3. Click Allow / Continue.")
        print("  Step 4. Copy the code shown on the final page.")
        print("  Step 5. Paste it into the input box that appears here.")
        print("═" * 68)
        print("\nAuthorisation URL:\n")
        print(auth_url)
        print()

        # ── Read code from Colab input (no browser on this machine) ──────────
        auth_code = input("Paste authorisation code here: ").strip()

        # Exchange code for tokens — pure HTTPS, zero local server
        flow.fetch_token(code=auth_code)
        creds = flow.credentials

        # Persist so next run is fully silent
        token_data = {
            "token":          creds.token,
            "refresh_token":  creds.refresh_token,
            "token_uri":      creds.token_uri,
            "client_id":      creds.client_id,
            "client_secret":  creds.client_secret,
            "scopes":         list(creds.scopes) if creds.scopes else SCOPES,
        }
        with open(token_file, "w") as f:
            _json.dump(token_data, f, indent=2)

        print(f"\nToken saved to {token_file!r}. Future runs will be fully silent.\n")
        log.info("Token saved to %s", token_file)

    service = build("gmail", "v1", credentials=creds)
    log.info("Gmail service authenticated successfully.")
    return service


# ╔══════════════════════════════════════════════════════════════════════════╗
# ║  API HELPER – RETRY / BACKOFF                                            ║
# ╚══════════════════════════════════════════════════════════════════════════╝

def api_call_with_retry(fn, *args, max_retries: int = 5, **kwargs) -> Any:
    """
    Execute a Gmail API callable with exponential backoff.

    Parameters
    ----------
    fn          : callable — e.g. service.users().messages().list
    max_retries : int      — maximum attempts before giving up
    """
    delay = 1.0
    for attempt in range(1, max_retries + 1):
        try:
            return fn(*args, **kwargs).execute()
        except HttpError as exc:
            status = exc.resp.status
            if status in (429, 500, 503):
                wait = delay * (2 ** (attempt - 1))
                log.warning(
                    "HTTP %d on attempt %d/%d — retrying in %.1fs …",
                    status, attempt, max_retries, wait,
                )
                time.sleep(wait)
            else:
                log.error("Non-retryable HTTP error %d: %s", status, exc)
                raise
        except Exception as exc:
            log.error("Unexpected error on attempt %d: %s", attempt, exc)
            if attempt == max_retries:
                raise
            time.sleep(delay * attempt)

    raise RuntimeError(f"API call failed after {max_retries} attempts.")


# ╔══════════════════════════════════════════════════════════════════════════╗
# ║  STEP 1 — BUILD GMAIL QUERY (server-side filtering)                     ║
# ╚══════════════════════════════════════════════════════════════════════════╝

def build_gmail_query(last_sync_date: str | None, extra_query: str = "") -> str:
    """
    Assemble the Gmail `q=` string that does ALL filtering server-side.

    [v2] This replaces the old per-email metadata API calls entirely.
    Gmail evaluates this before returning any IDs, so we pay zero extra
    API cost for relevance filtering.

    Query anatomy
    ─────────────
    after:<date>                  ← incremental sync cursor (timestamp delta)
    subject:(kw1 OR kw2 OR …)    ← keep-keyword filter on subject
    -from:fragment1 -from:…      ← drop spam/newsletter senders

    Parameters
    ----------
    last_sync_date : str | None  — 'YYYY/MM/DD' from cache, or None (first run)
    extra_query    : str         — any additional raw Gmail query terms

    Returns
    -------
    str — complete Gmail query string ready for the `q` parameter
    """
    parts: list[str] = []

    # ── 1. Timestamp delta (incremental sync) ────────────────────────────────
    # [v2] On first run this is empty — fetches all matching emails.
    # On every subsequent run this bounds the search to genuinely new mail.
    if last_sync_date:
        parts.append(f"after:{last_sync_date}")
        log.info("Incremental sync: fetching emails after %s", last_sync_date)
    else:
        log.info("First run — no sync cursor; fetching all matching emails.")

    # ── 2. Subject keyword filter (server-side) ──────────────────────────────
    # [v2] Replaces _KEEP_KEYWORDS_RE + per-email metadata API calls.
    # Gmail's subject: operator is case-insensitive.
    keywords = CONFIG["keep_keywords"]
    if keywords:
        kw_expr = " OR ".join(keywords)
        parts.append(f"subject:({kw_expr})")

    # ── 3. Sender exclusion (server-side) ────────────────────────────────────
    # [v2] Replaces _DROP_SENDER_RE + per-email metadata API calls.
    # Each fragment becomes a -from: exclusion term.
    for fragment in CONFIG["drop_sender_fragments"]:
        parts.append(f"-from:{fragment}")

    # ── 4. Caller-supplied extra terms ───────────────────────────────────────
    if extra_query:
        parts.append(extra_query)

    query = " ".join(parts)
    log.info("Gmail query: %r", query)
    return query


# ╔══════════════════════════════════════════════════════════════════════════╗
# ║  STEP 2 — FETCH MESSAGE IDs (incremental, query-filtered)               ║
# ╚══════════════════════════════════════════════════════════════════════════╝

def fetch_message_ids(
    service,
    cache: Cache,
    query: str,
    batch_size: int = 100,
) -> list[dict]:
    """
    Page through the Gmail list API and return only *new* message stubs.

    [v2] The query already contains the timestamp delta and keyword filter,
    so the result set is small before we even check the local cache.
    The cache check here guards against the rare edge case where an email
    falls inside the after: window but was already processed (e.g. pipeline
    was interrupted mid-run and restarted).

    Each stub: {"id": str, "threadId": str}
    """
    log.info("Fetching message IDs …")
    processed_ids = cache.get_all_processed_ids()
    log.info("Cache contains %d already-processed IDs.", len(processed_ids))

    new_messages: list[dict] = []
    page_token: str | None = None
    page_num = 0

    while True:
        page_num += 1
        params: dict[str, Any] = {
            "userId":     "me",
            "maxResults": batch_size,
            "q":          query,
        }
        if page_token:
            params["pageToken"] = page_token

        response = api_call_with_retry(
            service.users().messages().list, **params
        )
        time.sleep(CONFIG["api_delay_sec"])

        messages = response.get("messages", [])
        if not messages:
            break

        page_stubs = [s for s in messages if s["id"] not in processed_ids]
        new_messages.extend(page_stubs)
        page_new = len(page_stubs)

        log.info(
            "Page %d: %d returned by Gmail, %d genuinely new (total new: %d)",
            page_num, len(messages), page_new, len(new_messages),
        )

        page_token = response.get("nextPageToken")
        if not page_token:
            break

    log.info("ID fetch complete — %d new messages to process.", len(new_messages))
    return new_messages


# ╔══════════════════════════════════════════════════════════════════════════╗
# ║  STEP 3 — FETCH FULL EMAIL CONTENT                                      ║
# ╚══════════════════════════════════════════════════════════════════════════╝

def _decode_part(data: str) -> str:
    """URL-safe base64 decode Gmail payload data."""
    if not data:
        return ""
    try:
        return base64.urlsafe_b64decode(data + "==").decode("utf-8", errors="replace")
    except Exception:
        return ""


def _extract_body(payload: dict) -> tuple[str, str]:
    """
    Recursively walk MIME parts and return (html_body, plain_body).
    Prefers HTML for richer cleaning; plain text as fallback.
    """
    html_body  = ""
    plain_body = ""
    mime_type  = payload.get("mimeType", "")

    if mime_type == "text/plain":
        plain_body = _decode_part(payload.get("body", {}).get("data", ""))
    elif mime_type == "text/html":
        html_body = _decode_part(payload.get("body", {}).get("data", ""))
    elif mime_type.startswith("multipart/"):
        for part in payload.get("parts", []):
            h, p = _extract_body(part)
            html_body  = html_body  or h
            plain_body = plain_body or p

    return html_body, plain_body


def fetch_email_content(service, stub: dict) -> dict | None:
    """
    Download the full message for a single stub.

    Returns a raw record dict, or None on failure.
    """
    msg_id = stub["id"]
    try:
        raw = api_call_with_retry(
            service.users().messages().get,
            userId="me",
            id=msg_id,
            format="full",
        )
        time.sleep(CONFIG["api_delay_sec"])
    except Exception as exc:
        log.error("Failed to fetch content for %s: %s", msg_id, exc)
        return None

    headers = {
        h["name"].lower(): h["value"]
        for h in raw.get("payload", {}).get("headers", [])
    }
    html_body, plain_body = _extract_body(raw.get("payload", {}))

    # Parse timestamp from internalDate (ms since epoch)
    ts_ms = int(raw.get("internalDate", 0))
    timestamp = datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc).isoformat()

    return {
        "message_id": msg_id,
        "thread_id":  raw.get("threadId", ""),
        "sender":     headers.get("from", ""),
        "recipients": headers.get("to", ""),
        "subject":    headers.get("subject", ""),
        "timestamp":  timestamp,
        "_html_body": html_body,
        "_plain_body": plain_body,
    }


# ╔══════════════════════════════════════════════════════════════════════════╗
# ║  STEP 4 — EMAIL CLEANING PIPELINE                                       ║
# ╚══════════════════════════════════════════════════════════════════════════╝

# Pre-compile cleaning patterns
_QUOTED_LINE_RE   = re.compile(r"^>.*$", re.MULTILINE)
_MULTI_NEWLINE_RE = re.compile(r"\n{3,}")
_MULTI_SPACE_RE   = re.compile(r"[ \t]{2,}")
_URL_RE           = re.compile(r"https?://\S+", re.IGNORECASE)


def _html_to_text(html: str) -> str:
    """Strip HTML tags and decode entities cleanly."""
    soup = BeautifulSoup(html, "html.parser")

    # Remove invisible / non-content tags wholesale
    for tag in soup(["script", "style", "head", "meta", "link", "img"]):
        tag.decompose()

    # Preserve paragraph breaks
    for tag in soup.find_all(["p", "br", "div", "tr"]):
        tag.insert_after("\n")

    return soup.get_text(separator=" ")


def _remove_signature(text: str) -> str:
    """
    Truncate the email body at the first signature trigger line.
    Lines are checked case-insensitively after stripping.
    """
    lines = text.splitlines()
    cut_at = len(lines)

    for i, line in enumerate(lines):
        stripped = line.strip().lower()
        for trigger in CONFIG["signature_triggers"]:
            if stripped.startswith(trigger):
                cut_at = i
                break
        if cut_at < len(lines):
            break

    return "\n".join(lines[:cut_at])


def _normalize(text: str) -> str:
    """Normalize whitespace and remove stray URLs."""
    text = _QUOTED_LINE_RE.sub("", text)      # quoted reply lines
    text = _URL_RE.sub("", text)              # bare URLs
    text = _MULTI_SPACE_RE.sub(" ", text)     # collapse spaces
    text = _MULTI_NEWLINE_RE.sub("\n\n", text) # collapse blank lines
    return text.strip()


def clean_email(record: dict) -> dict:
    """
    Full cleaning pipeline for one raw email record.

    Pipeline
    ────────
    1. Prefer HTML body → convert to text; else use plain body
    2. Remove quoted replies
    3. Remove signature / footer
    4. Normalize whitespace
    5. Compute SHA-256 content hash (for dedup)

    Returns the record with `cleaned_body` and `body_hash` added.
    """
    html  = record.get("_html_body", "")
    plain = record.get("_plain_body", "")

    raw_text = _html_to_text(html) if html else plain
    text = _remove_signature(raw_text)
    text = _normalize(text)

    body_hash = hashlib.sha256(text.encode("utf-8")).hexdigest()

    record["cleaned_body"] = text
    record["body_hash"]    = body_hash
    return record


# ╔══════════════════════════════════════════════════════════════════════════╗
# ║  STEP 5 — SAVE OUTPUT                                                   ║
# ╚══════════════════════════════════════════════════════════════════════════╝

OUTPUT_COLUMNS = [
    "message_id", "thread_id", "sender", "recipients",
    "subject", "timestamp", "cleaned_body",
]


def save_output(records: list[dict], csv_path: str) -> pd.DataFrame:
    """
    Append cleaned records to the CSV and return the new-rows DataFrame.

    [v2] Excel export is deliberately NOT done here.  Reloading the full
    CSV and rewriting Excel after every batch is O(total_rows) work that
    compounds badly for large inboxes.  Call export_excel() once at the
    end of the pipeline run instead.

    Parameters
    ----------
    records  : list[dict] — cleaned records for this batch
    csv_path : str        — path to the append-safe CSV file
    """
    if not records:
        log.warning("No records to save in this batch.")
        return pd.DataFrame(columns=OUTPUT_COLUMNS)

    df_new = pd.DataFrame(records)[OUTPUT_COLUMNS]

    csv_exists = Path(csv_path).exists()
    df_new.to_csv(
        csv_path,
        mode="a",
        index=False,
        header=not csv_exists,   # write header only on first write
        encoding="utf-8-sig",    # BOM for Excel compatibility
    )
    log.info("CSV — appended %d rows → %s", len(df_new), csv_path)
    return df_new


def export_excel(csv_path: str, excel_path: str) -> None:
    """
    [v2] Read the complete CSV and write a single Excel file.

    Called ONCE at the end of a successful pipeline run, not per batch.
    This keeps I/O proportional to the actual number of new rows rather
    than O(total_rows * num_batches).
    """
    if not Path(csv_path).exists():
        log.warning("CSV not found — skipping Excel export.")
        return

    df_full = pd.read_csv(csv_path, encoding="utf-8-sig")
    df_full.to_excel(excel_path, index=False, engine="openpyxl")
    log.info("Excel exported → %s  (%d total rows)", excel_path, len(df_full))


# ╔══════════════════════════════════════════════════════════════════════════╗
# ║  MAIN ORCHESTRATOR                                                       ║
# ╚══════════════════════════════════════════════════════════════════════════╝

def process_batch(
    service,
    cache: Cache,
    batch: list[dict],
) -> list[dict]:
    """
    Fetch → clean → dedup one batch of stubs.

    Thread-safety contract
    ──────────────────────
    • API calls : sequential in this function (main thread)
    • Cleaning  : ThreadPoolExecutor — pure CPU, NO API or DB access
    • DB writes : back in this function (main thread) after pool joins

    [v2] Worker threads receive only the raw record dict and return a
    cleaned copy.  They never touch `cache` or `service`.
    """
    # ── 1. Fetch full content — sequential, rate-limited, main thread ─────────
    raw_records: list[dict] = []
    for stub in batch:
        record = fetch_email_content(service, stub)
        if record:
            raw_records.append(record)

    # ── 2. Clean in parallel — CPU work only, zero I/O ───────────────────────
    cleaned: list[dict] = []
    with ThreadPoolExecutor(max_workers=CONFIG["max_workers"]) as pool:
        futures = {pool.submit(clean_email, r): r["message_id"] for r in raw_records}
        for fut in as_completed(futures):
            try:
                cleaned.append(fut.result())
            except Exception as exc:
                log.error("Cleaning failed for %s: %s", futures[fut], exc)

    # ── 3. Dedup + cache writes — main thread only ────────────────────────────
    # [v2] All DB mutations happen here, sequentially, after the pool
    # has joined.  No lock contention; no concurrent SQLite writes.
    final: list[dict] = []
    ids_to_mark: list[str] = []   # [v2] collect for bulk insert

    for rec in cleaned:
        msg_id    = rec["message_id"]
        body_hash = rec["body_hash"]

        if cache.is_duplicate_body(body_hash):
            log.debug("SKIP (duplicate body): %s", msg_id)
            ids_to_mark.append(msg_id)   # mark so we don't re-fetch next run
            continue

        cache.register_body_hash(body_hash, msg_id)
        ids_to_mark.append(msg_id)
        final.append(rec)

    # [v2] Single bulk transaction instead of N individual INSERT calls
    cache.mark_processed_bulk(ids_to_mark)
    log.info(
        "Batch done — kept: %d, dupes dropped: %d, failed fetch: %d",
        len(final), len(cleaned) - len(final), len(batch) - len(raw_records),
    )
    return final


def find_credentials(filename: str = "credentials.json") -> str:
    """
    Locate credentials.json automatically across common environments.

    Search order
    ------------
    1. Path given directly (returned as-is if file exists)
    2. Google Colab upload dir  -> /content/<filename>
    3. Current working dir      -> ./<filename>
    4. Same folder as script    -> <script_dir>/<filename>
    5. Home directory           -> ~/<filename>

    Raises FileNotFoundError with a clear fix message if nothing is found.
    """
    candidates = [
        Path(filename),
        Path("/content") / filename,
        Path.cwd() / filename,
        Path(__file__).resolve().parent / filename,
        Path.home() / filename,
    ]
    for path in candidates:
        if path.exists():
            log.info("credentials.json located at: %s", path.resolve())
            return str(path.resolve())

    tried = "\n  ".join(str(p.resolve()) for p in candidates)
    raise FileNotFoundError(
        f"\n\ncredentials.json not found. Searched:\n  {tried}\n\n"
        f"Quick fixes:\n"
        f"  Colab : from google.colab import files; files.upload()\n"
        f"  Local : copy credentials.json to {Path.cwd()}\n"
        f"  Or    : run_pipeline(credentials_file='/full/path/credentials.json')"
    )


def run_pipeline(
    extra_query:      str = "",
    credentials_file: str | None = None,
    token_file:       str | None = None,
) -> pd.DataFrame:
    """
    End-to-end pipeline entry point.

    Parameters
    ----------
    extra_query      : str        -- additional raw Gmail query terms (optional)
    credentials_file : str | None -- explicit path to credentials.json.
                                     If omitted, find_credentials() searches
                                     /content/, cwd, script dir, ~ automatically.
    token_file       : str | None -- path to token.json (default: "token.json" in cwd).

    Colab usage
    -----------
    # Option A -- auto-detect after upload:
    from google.colab import files; files.upload()
    df = run_pipeline()

    # Option B -- explicit path (safest):
    df = run_pipeline(credentials_file="/content/credentials.json")
    """
    log.info("━" * 70)
    log.info("Gmail Extraction Pipeline v2 — START")
    log.info("━" * 70)

    # Priority: explicit arg > CONFIG value (if file exists) > auto-search
    creds_path = credentials_file or CONFIG["credentials_file"]
    if not Path(creds_path).exists():
        creds_path = find_credentials(Path(creds_path).name)

    token_path = token_file or CONFIG["token_file"]
    log.info("Credentials : %s", creds_path)
    log.info("Token file  : %s  (auto-created after first login)", token_path)

    service = authenticate(creds_path, token_path)
    cache   = Cache(CONFIG["db_file"])

    # Snapshot the run start time BEFORE any fetching so we don't miss
    # emails that arrive during a long run.
    run_start_date = datetime.now(tz=timezone.utc).strftime("%Y/%m/%d")

    try:
        # ── STEP 1: Build query (timestamp delta + server-side filters) ───────
        # [v2] last_sync_time replaces the manual after: query argument.
        last_sync = cache.get_last_sync_time()
        query = build_gmail_query(
            last_sync_date=last_sync,
            extra_query=extra_query,
        )

        # ── STEP 2: Fetch only new, pre-filtered message IDs ─────────────────
        stubs = fetch_message_ids(
            service, cache,
            query=query,
            batch_size=CONFIG["batch_size"],
        )

        if not stubs:
            log.info("No new messages — pipeline done.")
            # Still advance cursor so next run doesn't re-scan old window
            cache.set_last_sync_time(run_start_date)
            return pd.DataFrame(columns=OUTPUT_COLUMNS)

        # ── STEP 3–5: Batch fetch → clean → dedup ────────────────────────────
        batch_size = CONFIG["batch_size"]
        batches    = [stubs[i:i + batch_size] for i in range(0, len(stubs), batch_size)]
        all_records: list[dict] = []

        log.info(
            "Processing %d messages in %d batch(es) …",
            len(stubs), len(batches),
        )

        for idx, batch in enumerate(tqdm(batches, desc="Batches", unit="batch"), 1):
            log.info("Batch %d/%d — %d messages", idx, len(batches), len(batch))
            records = process_batch(service, cache, batch)
            if records:
                # [v2] CSV append per batch (lightweight); Excel written once at end
                save_output(records, CONFIG["output_csv"])
            all_records.extend(records)

        # ── STEP 6: Export Excel once — O(new_rows), not O(total_rows * batches)
        if all_records:
            export_excel(CONFIG["output_csv"], CONFIG["output_excel"])

        # ── STEP 7: Advance sync cursor ONLY after full success ───────────────
        # [v2] If the pipeline crashed mid-run, the cursor is NOT advanced,
        # so the next run re-scans the same window safely.
        cache.set_last_sync_time(run_start_date)

        total_cached = len(cache.get_all_processed_ids())
        log.info("━" * 70)
        log.info(
            "Pipeline complete — new rows saved: %d | ever processed: %d | next sync from: %s",
            len(all_records), total_cached, run_start_date,
        )
        log.info("━" * 70)
        return pd.DataFrame(all_records, columns=OUTPUT_COLUMNS) if all_records else pd.DataFrame(columns=OUTPUT_COLUMNS)

    finally:
        cache.close()


# ╔══════════════════════════════════════════════════════════════════════════╗
# ║  COLAB ENTRY POINT                                                       ║
# ╚══════════════════════════════════════════════════════════════════════════╝

if __name__ == "__main__":
    # Pass extra_query to narrow scope further, e.g. "label:inbox"
    df_result = run_pipeline(extra_query="")
    print(df_result.head(10).to_string())
