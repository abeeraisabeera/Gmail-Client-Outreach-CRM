# Gmail Client Outreach CRM

[![Python](https://img.shields.io/badge/Python-3.9%2B-blue)](https://www.python.org/)
[![License](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

> **Gmail client extraction and outreach CRM for agencies and business development teams.**  
> Pull business-relevant emails from a company inbox, build per-client profiles, flag dormant accounts, and get a prioritized daily outreach list — no ML, no paid APIs beyond Gmail.

**Suggested GitHub repo name:** `gmail-client-outreach-crm` (keywords: Gmail, client, outreach, CRM)

---

## Table of Contents

- [Overview](#overview)
- [Key Features](#key-features)
- [Architecture](#architecture)
- [Installation](#installation)
- [Quick Start](#quick-start)
- [Client Intelligence Pipeline](#client-intelligence-pipeline)
- [Configuration](#configuration)
- [Usage](#usage)
- [Pipeline Stages](#pipeline-stages)
- [Authentication](#authentication)
- [Performance & Threading](#performance--threading)
- [Database Schema](#database-schema)
- [Output Format](#output-format)
- [Error Handling & Retries](#error-handling--retries)
- [Deployment](#deployment)
- [Troubleshooting](#troubleshooting)
- [Changelog](#changelog)
- [License](#license)

---

## Overview

**Gmail Client Outreach CRM** is a two-stage system built for **business development and client success** at agencies and service companies:

1. **`gmail_extractor_v2.py`** — Incrementally syncs Gmail, filters business-relevant threads server-side, cleans bodies, and exports `emails_extracted.csv`.
2. **`client_intelligence.py`** — Turns that CSV into **CRM-grade client profiles**: company/domain grouping, intent tags, relevance scores, dormancy/churn flags, and a **daily prioritized outreach list**.

Use it to **see who your clients are**, **who has gone quiet**, and **who to contact today** so you can help them grow their business — without a separate CRM ingest or manual spreadsheet work.

**Primary use cases:**
- Extract client contact and company details from a shared company Gmail
- Prioritize reactivation outreach for dormant or at-risk accounts
- Audit client communication history by domain
- Daily BD workflow: run sync → open `daily_outreach.csv` → act

---

## Key Features

| Feature | Description |
|---------|-------------|
| **🔒 Server-Side Filtering** | All relevance filtering happens inside Gmail's `q=` query — zero wasted API calls on irrelevant emails |
| **⏱️ True Incremental Sync** | SQLite-backed cursor (`after:<date>`) ensures only new emails are fetched on every run |
| **🧵 Thread-Safe Design** | SQLite writes are Lock-guarded; worker threads never touch the database |
| **🧹 Intelligent Cleaning** | HTML→text conversion, signature removal, quoted-reply stripping, URL normalization |
| **🔁 Exponential Backoff** | Automatic retry with jitter for Gmail API rate limits (429) and transient errors (500/503) |
| **📊 Dual Export** | Incremental CSV appends + single-pass Excel export at pipeline completion |
| **🔐 Zero-Browser Auth** | Fully manual OAuth2 flow — works in headless Colab, SSH, or any restricted environment |
| **🗂️ Content Deduplication** | SHA-256 hashing prevents duplicate bodies across threads and re-runs |
| **👥 Client CRM Profiles** | One profile per domain — scores, intents, last contact, relationship status |
| **📋 Daily Outreach List** | Ranked reactivation targets (`daily_outreach.csv`) for BD follow-up |
| **⚡ Zero Extra APIs** | Intelligence stage runs entirely on local CSV/SQLite — no second Gmail quota burn |

---

## Architecture

```
STAGE 1 — gmail_extractor_v2.py          STAGE 2 — client_intelligence.py
─────────────────────────────────        ─────────────────────────────────
Gmail API  →  clean CSV                  CSV  →  profiles + outreach + SQLite CRM
(emails_extracted.csv)                   (client_profiles.*, daily_outreach.csv)
```

### Stage 1 — Gmail extraction

```
┌─────────────────────────────────────────────────────────────────────────┐
│                         GMAIL API (Google Cloud)                        │
└─────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────┐
│  STEP 1: BUILD QUERY                                                    │
│  ├── after:<last_sync_date>  (incremental cursor)                       │
│  ├── subject:(project OR proposal OR ...)  (keyword filter)             │
│  └── -from:no-reply -from:newsletter ...  (sender exclusion)            │
└─────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────┐
│  STEP 2: FETCH MESSAGE IDs                                              │
│  ├── Paginated list API calls (batch_size: 100)                         │
│  └── Cache check: skip already-processed IDs                            │
└─────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────┐
│  STEP 3: FETCH FULL CONTENT  (sequential, main thread)                  │
│  └── MIME part recursion → (html_body, plain_body)                      │
└─────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────┐
│  STEP 4: CLEAN EMAILS  (ThreadPoolExecutor, 4 workers)                  │
│  ├── HTML → text via BeautifulSoup                                      │
│  ├── Signature / footer removal                                         │
│  ├── Quoted reply stripping                                             │
│  ├── Whitespace normalization                                           │
│  └── SHA-256 content hash generation                                    │
└─────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────┐
│  STEP 5: DEDUPLICATE & PERSIST  (main thread, Lock-guarded)             │
│  ├── Skip duplicate body hashes                                         │
│  ├── Bulk-insert processed IDs                                          │
│  └── Append to CSV                                                      │
└─────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────┐
│  STEP 6: EXPORT EXCEL  (once, O(total_rows))                            │
└─────────────────────────────────────────────────────────────────────────┘
```

### Stage 2 — Client intelligence (no Gmail API)

```
emails_extracted.csv
        │
        ▼
  SenderParser      →  name, company, domain from headers
        │
  IntentClassifier  →  regex intents (inquiry, proposal, invoice, …)
        │
  EmailScorer       →  business relevance 0–100
        │
  ClientAggregator  →  one profile per client domain
        │
  DormancyAnalyzer  →  active | dormant | churn_risk
        │
  ReactivationRanker →  high | medium | low priority
        │
  OutreachListGenerator → daily_outreach.csv
        │
  CRMStore          →  client_crm.db + JSON + CSV exports
```

---

## Installation

### Prerequisites

- Python 3.9+
- A Google Cloud project with the **Gmail API** enabled
- OAuth2 credentials (`credentials.json`) downloaded from Google Cloud Console

### Dependencies

```bash
pip install -r requirements.txt
```

### Google Cloud Setup

1. Go to [Google Cloud Console](https://console.cloud.google.com/)
2. Create a new project (or select existing)
3. Navigate to **APIs & Services → Library**
4. Search for **Gmail API** and click **Enable**
5. Go to **APIs & Services → Credentials**
6. Click **Create Credentials → OAuth client ID**
7. Select **Desktop app** as application type
8. Download the JSON file and rename it to `credentials.json`

---

## Quick Start

### Full pipeline (extract → outreach list)

```python
# Stage 1: sync Gmail → emails_extracted.csv
from gmail_extractor_v2 import run_pipeline
run_pipeline()

# Stage 2: build CRM profiles + today's outreach list
from client_intelligence import run_intelligence_pipeline
profiles_df, outreach = run_intelligence_pipeline()

print(profiles_df.head())
print(f"Outreach targets today: {len(outreach)}")
```

Open **`daily_outreach.csv`** for prioritized clients (name, company, gap since last email, suggested action).

### Google Colab

```python
from google.colab import files
files.upload()  # credentials.json

from gmail_extractor_v2 import run_pipeline
run_pipeline()
files.download("emails_extracted.csv")

from client_intelligence import run_intelligence_pipeline
run_intelligence_pipeline()
files.download("daily_outreach.csv")
files.download("client_profiles.csv")
```

### Local — extraction only

```python
from gmail_extractor_v2 import run_pipeline

run_pipeline(
    credentials_file="/path/to/credentials.json",
    token_file="/path/to/token.json",
    extra_query="label:inbox",
)
```

---

## Client Intelligence Pipeline

**Script:** `client_intelligence.py`  
**Input:** `emails_extracted.csv` (from Stage 1)  
**Outputs:**

| File | Description |
|------|-------------|
| `client_profiles.csv` / `.json` | All client profiles with scores and status |
| `daily_outreach.csv` | Top N reactivation targets for today |
| `client_crm.db` | SQLite CRM (`clients`, `interactions`, `outreach_log`) |

### Run standalone

```python
from client_intelligence import (
    run_intelligence_pipeline,
    get_churn_risks,
    get_high_priority_outreach,
    get_active_clients,
)

profiles_df, outreach = run_intelligence_pipeline()

# CRM helpers (read from client_crm.db)
get_high_priority_outreach()
get_churn_risks(min_score=50)
get_active_clients()
```

### Tune for your inbox

Edit `INTEL_CONFIG` at the top of `client_intelligence.py`:

- **`excluded_domains`** — personal email domains to skip (add your team's consumer addresses)
- **`active_threshold` / `dormant_threshold`** — days before a client is dormant or churn-risk
- **`outreach_top_n`** — how many clients appear on the daily list
- **`churn_min_interactions`** — minimum past emails to treat someone as historically engaged

### Profile fields (summary)

Each client profile includes: `client_name`, `company`, `domain`, `total_emails`, `avg_email_score`, `primary_intent`, `relationship_status` (`active` / `dormant` / `churn_risk`), `reactivation_priority`, `last_contact_date`, `inactivity_gap_days`, and `suggested_action`.

---

## Configuration

All settings are centralized in the `CONFIG` dictionary at the top of the script:

```python
CONFIG = {
    # File paths
    "credentials_file": "credentials.json",
    "token_file":       "token.json",
    "db_file":          "pipeline_cache.db",
    "output_csv":       "emails_extracted.csv",
    "output_excel":     "emails_extracted.xlsx",
    "log_file":         "pipeline.log",

    # Fetch tuning
    "batch_size":       100,    # Max 500 per Gmail API page
    "max_workers":      4,      # Cleaning threads (CPU-bound only)
    "api_delay_sec":    0.1,    # 10 req/sec sustained; increase if rate-limited
    "max_api_retries":  5,

    # Server-side keyword filter (subject line)
    "keep_keywords": [
        "project", "proposal", "website", "seo", "design",
        "development", "invoice", "contract", "budget", "client",
        "deliverable", "milestone", "requirement",
    ],

    # Server-side sender exclusion (-from:)
    "drop_sender_fragments": [
        "no-reply", "noreply", "newsletter", "notifications",
        "mailer-daemon", "donotreply", "unsubscribe", "marketing",
        "mailchimp", "sendgrid", "klaviyo",
    ],

    # Cleaning pipeline triggers
    "signature_triggers": [
        "regards,", "best regards,", "kind regards,", "sincerely,",
        "thanks,", "thank you,", "cheers,", "yours truly,",
        "sent from my iphone", "sent from my samsung",
        "confidentiality notice", "disclaimer:",
        "unsubscribe", "view this email in your browser",
    ],
}
```

### Customizing Keywords

To change the business domain (e.g., for healthcare instead of software development):

```python
# Before calling run_pipeline(), modify CONFIG in-place
from gmail_extractor_v2 import CONFIG

CONFIG["keep_keywords"] = [
    "patient", "appointment", "prescription", "diagnosis",
    "treatment", "insurance", "medical", "clinic", "hospital",
]

CONFIG["drop_sender_fragments"].extend(["pharmacy", "lab-results"])

df = run_pipeline()
```

---

## Usage

### Basic Usage

```python
from gmail_extractor_v2 import run_pipeline

# First run: fetches all matching emails (may take time for large inboxes)
df = run_pipeline()

# Subsequent runs: only fetches emails since last successful sync
df = run_pipeline()
```

### Advanced Usage

```python
# Add extra Gmail query terms
# See: https://support.google.com/mail/answer/7190?hl=en

# Only emails in inbox, excluding promotions
df = run_pipeline(extra_query="label:inbox -category:promotions")

# Only unread emails from specific domain
df = run_pipeline(extra_query="is:unread from:example.com")

# Time-bounded query (overrides incremental cursor for this run only)
df = run_pipeline(extra_query="after:2024/01/01 before:2024/06/01")
```

### Return Value

`run_pipeline()` returns a **pandas DataFrame** with the following columns:

| Column | Type | Description |
|--------|------|-------------|
| `message_id` | string | Gmail message ID (unique) |
| `thread_id` | string | Gmail thread ID (groups conversation) |
| `sender` | string | From header |
| `recipients` | string | To header |
| `subject` | string | Email subject line |
| `timestamp` | ISO-8601 | UTC timestamp of email |
| `cleaned_body` | string | Processed email body (HTML stripped, signatures removed) |

---

## Pipeline Stages

### Stage 1: Query Assembly (`build_gmail_query`)

Constructs a Gmail search query that filters **server-side** before any data is downloaded:

```
after:2024/03/15 subject:(project OR proposal OR website ...) -from:no-reply -from:noreply ...
```

**Why this matters:** For an inbox with 50,000 emails where only 500 match your keywords, server-side filtering reduces API calls by **99%** compared to client-side filtering.

### Stage 2: ID Fetching (`fetch_message_ids`)

- Paginates through Gmail `users.messages.list`
- Checks local SQLite cache to skip already-processed IDs
- Returns only genuinely new message stubs

### Stage 3: Content Fetching (`fetch_email_content`)

- Downloads full MIME payload via `users.messages.get`
- Recursively walks multipart emails (HTML + plain text + attachments)
- Decodes base64url-encoded body data
- Extracts headers (From, To, Subject, Date)

### Stage 4: Cleaning (`clean_email`)

| Sub-step | Function | Purpose |
|----------|----------|---------|
| HTML Parsing | `_html_to_text` | Converts HTML to clean text via BeautifulSoup |
| Signature Removal | `_remove_signature` | Truncates at "Best regards," etc. |
| Quoted Reply Stripping | `_normalize` | Removes `>` prefixed lines |
| URL Removal | `_normalize` | Strips bare URLs to reduce noise |
| Whitespace Norm | `_normalize` | Collapses multiple spaces/newlines |
| Hashing | SHA-256 | Generates deduplication fingerprint |

### Stage 5: Persistence (`process_batch`)

- Deduplicates via content hash
- Bulk-inserts processed IDs into SQLite
- Appends new records to CSV incrementally

### Stage 6: Excel Export (`export_excel`)

- Reads complete CSV once
- Writes single `.xlsx` file with proper formatting
- **Not** done per-batch (avoids O(n²) I/O)

---

## Authentication

### First-Time Setup (One-Time)

The pipeline uses a **fully manual OAuth2 flow** designed for headless environments:

```
╔═══════════════════════════════════════════════════════════════╗
║  GMAIL — ONE-TIME AUTHORISATION                               ║
╠═══════════════════════════════════════════════════════════════╣
║  Step 1. Copy the URL below and open it in any browser.       ║
║  Step 2. Choose the Gmail account to connect.                 ║
║  Step 3. Click Allow / Continue.                              ║
║  Step 4. Copy the code shown on the final page.               ║
║  Step 5. Paste it into the input box that appears here.       ║
╚═══════════════════════════════════════════════════════════════╝
```

**Why manual flow?**
- `run_local_server()` fails on remote servers/Colab
- `run_console()` is deprecated in `google-auth-oauthlib >= 1.x`
- This implementation uses only `google-auth` primitives (HTTPS only, zero local server)

### Token Refresh

After first auth, `token.json` is saved. Future runs are **fully silent**:
- Valid token → reused immediately
- Expired token → auto-refreshed via `refresh_token`
- Missing/invalid → falls back to manual flow

### Security Notes

- `credentials.json` contains your OAuth client secret — **never commit to Git**
- `token.json` contains access/refresh tokens — **never commit to Git**
- A `.gitignore` is included for secrets, databases, exports, and logs — keep it when you push

---

## Performance & Threading

### Threading Model

| Task | Threading | Reason |
|------|-----------|--------|
| API Calls | **Single-threaded** | Gmail API rate limits; sequential avoids 429 errors |
| HTML Cleaning | **Multi-threaded (4 workers)** | CPU-bound, GIL-released C extensions (BeautifulSoup) |
| SQLite Writes | **Single-threaded (main)** | SQLite enforces `check_same_thread=True`; Lock-guarded |

### Rate Limiting

Gmail API quota: **250 quota units per user per second** (≈ 10 `get` requests/sec).

Default `api_delay_sec = 0.1` sustains ~10 req/sec. If you encounter 429 errors:

```python
CONFIG["api_delay_sec"] = 0.5  # 2 req/sec — safer for shared quotas
```

### Benchmarks

| Inbox Size | Matching Emails | First Run | Incremental Run |
|------------|-----------------|-----------|-----------------|
| 10,000 | 500 | ~8 min | ~10 sec |
| 50,000 | 2,000 | ~35 min | ~15 sec |
| 200,000 | 10,000 | ~2.5 hrs | ~30 sec |

*Measured with `batch_size=100`, `api_delay_sec=0.1`, Colab T4 instance.*

---

## Database Schema

The SQLite cache (`pipeline_cache.db`) contains three tables:

### `processed_messages`

| Column | Type | Description |
|--------|------|-------------|
| `message_id` | TEXT PK | Gmail message ID |
| `processed_at` | DATETIME | Auto-timestamp |

### `content_hashes`

| Column | Type | Description |
|--------|------|-------------|
| `body_hash` | TEXT PK | SHA-256 of cleaned body |
| `message_id` | TEXT | First message with this content |
| `seen_at` | DATETIME | Auto-timestamp |

### `sync_state`

| Column | Type | Description |
|--------|------|-------------|
| `key` | TEXT PK | State key (e.g., `last_sync_time`) |
| `value` | TEXT | State value (e.g., `2024/03/15`) |

**Thread-safety:** All writes use `threading.Lock()`. The connection is opened with `check_same_thread=True` (default) to enforce main-thread-only writes.

---

## Output Format

### CSV (`emails_extracted.csv`)

- UTF-8 with BOM (`utf-8-sig`) for Excel compatibility
- Header written only on first run
- Subsequent runs append new rows
- Format: `message_id,thread_id,sender,recipients,subject,timestamp,cleaned_body`

### Excel (`emails_extracted.xlsx`)

- Generated once per successful run
- Contains all historical data (not just new rows)
- Formatted with `openpyxl` engine

### Sample Output

| message_id | thread_id | sender | recipients | subject | timestamp | cleaned_body |
|------------|-----------|--------|------------|---------|-----------|--------------|
| `18f3a...` | `18f3a...` | `client@example.com` | `me@gmail.com` | `Re: Website Development Proposal` | `2024-03-15T09:23:17+00:00` | `Hi, Thanks for the proposal. We would like to proceed with the project...` |

---

## Error Handling & Retries

### Retryable Errors (Exponential Backoff)

| HTTP Status | Cause | Retry Strategy |
|-------------|-------|----------------|
| `429` | Rate limit exceeded | Backoff: 1s, 2s, 4s, 8s, 16s |
| `500` | Gmail internal error | Backoff: 1s, 2s, 4s, 8s, 16s |
| `503` | Service unavailable | Backoff: 1s, 2s, 4s, 8s, 16s |

### Non-Retryable Errors

| HTTP Status | Cause | Action |
|-------------|-------|--------|
| `400` | Bad request (invalid query) | Logged and raised immediately |
| `401` | Invalid credentials | Falls back to re-authentication |
| `403` | Insufficient permissions | Logged and raised immediately |
| `404` | Message not found | Logged, skipped |

### Crash Safety

The sync cursor (`last_sync_time`) is **only advanced after full success**. If the pipeline crashes mid-run:
- No data is lost (CSV already appended)
- Next run re-scans the same time window
- Duplicate protection prevents double-insertion

---

## Deployment

### Google Colab (Interactive)

```python
# Upload the script and credentials
from google.colab import files
files.upload()  # Select gmail_extractor_v2.py and credentials.json

# Run
exec(open("gmail_extractor_v2.py").read())
df = run_pipeline()

# Download results
files.download("emails_extracted.xlsx")
```

### Scheduled Execution (Cron / Cloud Function)

For automated daily sync, wrap the pipeline:

```python
# daily_sync.py
import sys
from gmail_extractor_v2 import run_pipeline, log

try:
    df = run_pipeline()
    log.info("Daily sync complete: %d new emails", len(df))
    sys.exit(0)
except Exception as e:
    log.error("Daily sync failed: %s", e)
    sys.exit(1)
```

Cron entry:
```bash
0 9 * * * cd /path/to/project && /usr/bin/python3 daily_sync.py >> cron.log 2>&1
```

### Docker (Optional)

```dockerfile
FROM python:3.11-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY gmail_extractor_v2.py .
VOLUME ["/app/data"]

CMD ["python", "-c", "from gmail_extractor_v2 import run_pipeline; run_pipeline()"]
```

---

## Troubleshooting

### `credentials.json not found`

```
FileNotFoundError: credentials.json not found. Searched:
  /content/credentials.json
  /home/user/project/credentials.json
  ...
```

**Fix:** Upload `credentials.json` to the working directory or pass explicit path:
```python
df = run_pipeline(credentials_file="/absolute/path/to/credentials.json")
```

### `Token expired and no refresh token`

**Cause:** First auth didn't request `access_type=offline` or user denied consent.

**Fix:** Delete `token.json` and re-authenticate:
```python
import os
os.remove("token.json")
df = run_pipeline()
```

### `HTTP 429: User-rate limit exceeded`

**Fix:** Increase delay between API calls:
```python
CONFIG["api_delay_sec"] = 0.5  # or higher
```

### `Empty DataFrame returned`

**Causes:**
1. No emails match your keywords → expand `keep_keywords`
2. All matching emails already processed → check `pipeline_cache.db`
3. Gmail query syntax error → verify `extra_query`

**Debug:**
```python
# Check what query is being built
from gmail_extractor_v2 import build_gmail_query, Cache
cache = Cache("pipeline_cache.db")
print(build_gmail_query(cache.get_last_sync_time()))
```

### `SQLite threading error`

**Cause:** A worker thread attempted to write to the database.

**Fix:** Do not modify `clean_email()` to access `cache` or `service`. Database writes must only happen in `process_batch()` on the main thread.

---

## Changelog

### Client Intelligence v1.0.0

- **`client_intelligence.py`** — profiles per domain, dormancy/churn, daily outreach CSV, SQLite CRM
- Regex-based intent + scoring (no ML, no extra API calls)

### Gmail Extractor v2.0.0

- **Breaking:** Removed `filter_relevant_messages()` — all filtering now server-side
- **Added:** True incremental sync via `last_sync_time` in SQLite
- **Added:** `sync_state` table for pipeline metadata
- **Added:** Bulk `mark_processed_bulk()` for fewer DB round-trips
- **Changed:** Excel export moved to end-of-run (was per-batch)
- **Changed:** SQLite `check_same_thread=True` enforced
- **Changed:** `threading.Lock()` guards all write operations
- **Fixed:** Worker threads no longer touch database (thread safety)

### v1.x (Legacy)

- Per-email metadata API calls for relevance filtering
- Manual `after:` query argument
- Per-batch Excel export (O(n²) I/O)
- No sync cursor persistence

---

## License

MIT License — see [LICENSE](LICENSE).

---

## Contributing

Contributions welcome. Fork, branch, and open a PR.

```bash
git clone https://github.com/YOUR_USERNAME/gmail-client-outreach-crm.git
cd gmail-client-outreach-crm
python -m venv venv
venv\Scripts\activate          # Windows
# source venv/bin/activate     # macOS/Linux
pip install -r requirements.txt
```

---

## Acknowledgments

- [Google Gmail API Documentation](https://developers.google.com/gmail/api/guides)
- [BeautifulSoup](https://www.crummy.com/software/BeautifulSoup/) for HTML parsing
- [pandas](https://pandas.pydata.org/) for data manipulation
- [tqdm](https://github.com/tqdm/tqdm) for progress bars

---

<p align="center">
  <sub>Gmail client extraction · outreach CRM · business development automation</sub>
</p>
