"""
Gmail Client Intelligence Pipeline
====================================
Converts emails_extracted.csv (from gmail_extractor_v2.py) into a
CRM-grade client intelligence dataset.

Author  : Senior Python Engineer
Version : 1.0.0

Zero Gmail API calls in this module.
All intelligence is derived from locally cached email data.

Architecture
────────────
  emails_extracted.csv
         │
         ▼
  ┌──────────────────┐
  │  SenderParser    │  name / company / domain from headers
  └────────┬─────────┘
           │
  ┌────────▼─────────┐
  │ IntentClassifier │  regex-based intent detection (no ML)
  └────────┬─────────┘
           │
  ┌────────▼─────────┐
  │  EmailScorer     │  per-email business relevance score (0–100)
  └────────┬─────────┘
           │
  ┌────────▼─────────┐
  │ ClientAggregator │  group emails → one profile per domain
  └────────┬─────────┘
           │
  ┌────────▼─────────┐
  │ DormancyAnalyzer │  active / dormant / churn_risk classification
  └────────┬─────────┘
           │
  ┌────────▼─────────┐
  │  Reactivation    │  priority = high | medium | low
  │    Ranker        │
  └────────┬─────────┘
           │
  ┌────────▼──────────────┐
  │ OutreachListGenerator │  daily actionable list
  └────────┬──────────────┘
           │
  ┌────────▼─────────┐
  │    CRMStore      │  SQLite schema + JSON + CSV export
  └──────────────────┘
"""

# ── Standard library ────────────────────────────────────────────────────────
import json
import logging
import re
import sqlite3
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from email.utils import parseaddr
from pathlib import Path
from typing import Any

# ── Third-party ──────────────────────────────────────────────────────────────
import pandas as pd
from tqdm import tqdm

# ╔══════════════════════════════════════════════════════════════════════════╗
# ║  CONFIGURATION                                                           ║
# ╚══════════════════════════════════════════════════════════════════════════╝

INTEL_CONFIG = {
    # ── Input (produced by gmail_extractor_v2.py) ────────────────────────────
    "input_csv":    "emails_extracted.csv",

    # ── Output paths ─────────────────────────────────────────────────────────
    "crm_db":            "client_crm.db",
    "profiles_json":     "client_profiles.json",
    "profiles_csv":      "client_profiles.csv",
    "outreach_csv":      "daily_outreach.csv",
    "log_file":          "intelligence.log",

    # ── Dormancy thresholds (days) ────────────────────────────────────────────
    "active_threshold":      60,   # ≤ 60 days → active
    "dormant_threshold":     180,  # 60–180 days → dormant
    # > 180 days + historically active → churn_risk

    # ── Churn risk: min past interactions to be "historically active" ─────────
    "churn_min_interactions": 3,

    # ── Reactivation: top N clients per daily outreach list ───────────────────
    "outreach_top_n": 20,

    # ── Domains to always exclude from CRM (noisy corporate infra) ───────────
    "excluded_domains": {
        "gmail.com", "yahoo.com", "hotmail.com", "outlook.com",
        "icloud.com", "me.com", "googlemail.com",
        # add personal domains specific to your inbox here
    },

    # ── Known automated sender signals (local check, no API) ─────────────────
    "auto_sender_patterns": [
        r"no[-.]?reply", r"noreply", r"donotreply", r"notifications?@",
        r"alerts?@", r"mailer-daemon", r"postmaster", r"bounce",
        r"newsletter", r"unsubscribe", r"marketing@", r"info@.*mailchimp",
        r"@.*sendgrid", r"@.*klaviyo", r"@.*hubspot",
    ],
}

# ╔══════════════════════════════════════════════════════════════════════════╗
# ║  LOGGING                                                                 ║
# ╚══════════════════════════════════════════════════════════════════════════╝

def _setup_logging(log_file: str) -> logging.Logger:
    logger = logging.getLogger("client_intelligence")
    if logger.handlers:          # prevent duplicate handlers on re-import
        return logger
    logger.setLevel(logging.INFO)
    fmt = logging.Formatter(
        "[%(asctime)s] %(levelname)-8s %(funcName)-28s %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    sh = logging.StreamHandler()
    sh.setFormatter(fmt)
    fh = logging.FileHandler(log_file, encoding="utf-8")
    fh.setFormatter(fmt)
    logger.addHandler(sh)
    logger.addHandler(fh)
    return logger


log = _setup_logging(INTEL_CONFIG["log_file"])

# ╔══════════════════════════════════════════════════════════════════════════╗
# ║  INTENT CLASSIFICATION                                                   ║
# ║  Pure regex — zero API dependency                                        ║
# ╚══════════════════════════════════════════════════════════════════════════╝

# Ordered by specificity: more specific intents first so the first match wins.
# Each entry: (intent_label, compiled_regex, score_contribution)
_INTENT_RULES: list[tuple[str, re.Pattern, int]] = [
    # ── invoice / payment ────────────────────────────────────────────────────
    ("invoice", re.compile(
        r"\b(invoice|billing|payment\s+due|overdue|receipt|transaction"
        r"|amount\s+(owed|due)|pay\s+now|outstanding\s+balance)\b",
        re.IGNORECASE,
    ), 20),

    # ── proposal / negotiation ───────────────────────────────────────────────
    ("proposal", re.compile(
        r"\b(proposal|quotation|estimate|bid|scope\s+of\s+work"
        r"|contract|offer|terms|pricing|negotiate|retainer)\b",
        re.IGNORECASE,
    ), 25),

    # ── support / issue — checked BEFORE project to catch "website is down" ──
    # (urgency signals are higher specificity than general project keywords)
    ("support", re.compile(
        r"\b(issue|bug|problem|error|broken|fix|urgent|asap"
        r"|not\s+working|help\s+needed|support\s+request|ticket"
        r"|is\s+down|went\s+down|crashing|offline|outage)\b",
        re.IGNORECASE,
    ), 15),

    # ── active project work ──────────────────────────────────────────────────
    ("project", re.compile(
        r"\b(project|milestone|deliverable|deadline|phase|sprint|timeline"
        r"|launch|go[-\s]?live|website|redesign|development|seo|design"
        r"|revision|feedback|approve|sign[-\s]?off)\b",
        re.IGNORECASE,
    ), 30),

    # ── sales inquiry ────────────────────────────────────────────────────────
    ("inquiry", re.compile(
        r"\b(inquir|question|interested|learn\s+more|more\s+information"
        r"|do\s+you\s+offer|how\s+much|what\s+does|would\s+like\s+to\s+know"
        r"|can\s+you|getting\s+started|reach\s+out)\b",
        re.IGNORECASE,
    ), 10),
]

# Pre-compile automated sender pattern
_AUTO_SENDER_RE = re.compile(
    "|".join(INTEL_CONFIG["auto_sender_patterns"]), re.IGNORECASE
)


def classify_intent(subject: str, body: str) -> tuple[str, int]:
    """
    Return (intent_type, score_contribution) using pure regex matching.

    Checks subject first (higher signal), then body.
    Returns ("other", 5) if no rule matches.

    No API calls. No ML. Deterministic and explainable.
    """
    text = f"{subject} {body[:800]}"  # subject + first 800 chars of body
    for intent, pattern, score in _INTENT_RULES:
        if pattern.search(text):
            return intent, score
    return "other", 5


# ╔══════════════════════════════════════════════════════════════════════════╗
# ║  SENDER PARSING                                                          ║
# ║  Extracts name / company / domain from raw From: header                 ║
# ╚══════════════════════════════════════════════════════════════════════════╝

# Common personal email domains — sender company from these is "unknown"
_PERSONAL_DOMAINS = {
    "gmail.com", "yahoo.com", "hotmail.com", "outlook.com",
    "icloud.com", "me.com", "aol.com", "live.com", "googlemail.com",
    "protonmail.com", "zoho.com",
}

# Words to strip from display names when guessing company
_NAME_NOISE = re.compile(
    r"\b(via|from|at|the|team|no[-.]?reply|support|info|hello|hi)\b",
    re.IGNORECASE,
)

# Splits "John Smith" vs "Smith, John" (RFC 2822 comma form)
_NAME_COMMA_RE = re.compile(r"^(\w[\w\s'-]+),\s*(\w[\w\s'-]+)$")


def parse_sender(raw_from: str) -> dict[str, str]:
    """
    Parse a raw From: header into structured fields.

    Input examples
    ──────────────
    "John Smith <john@acme.com>"
    "john@acme.com"
    "Acme Corp <info@acme.com>"
    "\"Support Team\" <support@helpdesk.tools>"

    Returns
    ───────
    {
        "client_name" : "John Smith",
        "company"     : "Acme Corp",   # best guess; may equal domain root
        "domain"      : "acme.com",
        "email"       : "john@acme.com",
        "is_automated": bool,
    }
    """
    display_name, email_addr = parseaddr(raw_from)
    email_addr = email_addr.lower().strip()

    # ── Domain ───────────────────────────────────────────────────────────────
    domain = email_addr.split("@")[-1] if "@" in email_addr else ""

    # ── Automated sender detection (local only) ───────────────────────────────
    is_automated = bool(_AUTO_SENDER_RE.search(email_addr) or
                        _AUTO_SENDER_RE.search(display_name))

    # ── Client name ──────────────────────────────────────────────────────────
    # RFC 2822 "Last, First" → "First Last"
    display_name = display_name.strip().strip('"').strip("'")
    m = _NAME_COMMA_RE.match(display_name)
    if m:
        display_name = f"{m.group(2)} {m.group(1)}"

    client_name = display_name if display_name else email_addr.split("@")[0]

    # ── Company name ─────────────────────────────────────────────────────────
    company = _infer_company(display_name, domain)

    return {
        "client_name":  _clean_name(client_name),
        "company":      company,
        "domain":       domain,
        "email":        email_addr,
        "is_automated": is_automated,
    }


def _clean_name(name: str) -> str:
    """Title-case and remove obvious noise tokens."""
    name = _NAME_NOISE.sub("", name).strip()
    # If it looks like an email username, humanize it
    if re.match(r"^[\w.+-]+$", name):
        name = name.replace(".", " ").replace("_", " ").replace("-", " ")
    return " ".join(w.capitalize() for w in name.split()) or name


def _infer_company(display_name: str, domain: str) -> str:
    """
    Best-effort company name inference — no API, no lookup service.

    Priority
    ────────
    1. Display name itself if it looks like a company (has 2+ words or
       contains Inc/LLC/Ltd/Corp/Co).
    2. Domain root, title-cased (e.g. "acme.com" → "Acme").
    3. "Unknown" for personal domains.
    """
    # Does display_name look like a company rather than a person?
    company_signals = re.search(
        r"\b(inc|llc|ltd|corp|co|group|agency|studio|labs?|tech|solutions?"
        r"|digital|media|consulting|services?|systems?|partners?|ventures?)\b",
        display_name, re.IGNORECASE,
    )
    if company_signals or (display_name and len(display_name.split()) >= 3):
        cleaned = _NAME_NOISE.sub("", display_name).strip()
        if cleaned:
            return " ".join(w.capitalize() for w in cleaned.split())

    if not domain or domain in _PERSONAL_DOMAINS:
        return "Unknown"

    # Fall back to domain root (strip TLD + subdomains)
    root = domain.split(".")[-2] if domain.count(".") >= 1 else domain
    return root.replace("-", " ").replace("_", " ").title()


# ╔══════════════════════════════════════════════════════════════════════════╗
# ║  EMAIL SCORER                                                            ║
# ║  Computes per-email business relevance score (0–100)                    ║
# ╚══════════════════════════════════════════════════════════════════════════╝

def score_email(
    sender_info: dict,
    intent_type: str,
    intent_score: int,
    subject: str,
    body: str,
) -> int:
    """
    Score a single email on a 0–100 scale.

    Scoring breakdown
    ──────────────────
    +40   genuine human sender (not automated, has real display name)
    +0–30 intent contribution (project=30, proposal=25, invoice=20 …)
    +0–20 subject quality signals (budget/client/urgent keywords)
    -50   automated sender (effectively drops to 0 or negative → clamped to 0)

    Score is clamped to [0, 100].
    """
    score = 0

    # ── Automated penalty (hard drop) ────────────────────────────────────────
    if sender_info["is_automated"]:
        return 0                   # automated emails carry no business signal

    # ── Base: genuine human sender ────────────────────────────────────────────
    has_real_name = bool(
        sender_info["client_name"]
        and not re.match(r"^[\w.+-]+$", sender_info["client_name"].strip())
    )
    score += 40 if has_real_name else 20   # real name vs bare email-username

    # ── Intent contribution ───────────────────────────────────────────────────
    score += intent_score

    # ── Subject quality signals ───────────────────────────────────────────────
    subject_lower = subject.lower()
    quality_keywords = [
        "budget", "client", "urgent", "signed", "approved", "confirm",
        "next steps", "follow up", "follow-up", "action required",
        "revised", "final", "completed", "kickoff", "onboard",
    ]
    matches = sum(1 for kw in quality_keywords if kw in subject_lower)
    score += min(matches * 5, 20)   # up to +20 from subject quality

    return max(0, min(100, score))


# ╔══════════════════════════════════════════════════════════════════════════╗
# ║  CLIENT AGGREGATOR                                                       ║
# ║  Groups per-email records into one profile per client domain            ║
# ╚══════════════════════════════════════════════════════════════════════════╝

def aggregate_clients(email_records: list[dict]) -> dict[str, dict]:
    """
    Collapse N email records into one profile dict keyed by domain.

    Aggregation rules
    ──────────────────
    client_name           → most-frequent non-empty name for this domain
    company               → most-frequent non-"Unknown" company for this domain
    intent_type           → most-frequent intent across all emails
    business_relevance_score → mean of per-email scores (rounded)
    interaction_frequency → count of emails
    last_interaction_date → max timestamp across emails
    all_message_ids       → set of message_ids (for dedup guard)

    Parameters
    ----------
    email_records : list[dict]  — processed email dicts (see _enrich_row)

    Returns
    -------
    dict[str, dict]  — {domain: client_profile_dict}
    """
    buckets: dict[str, list[dict]] = defaultdict(list)
    for rec in email_records:
        domain = rec.get("domain", "")
        if not domain or domain in INTEL_CONFIG["excluded_domains"]:
            continue
        buckets[domain].append(rec)

    profiles: dict[str, dict] = {}

    for domain, emails in buckets.items():
        # ── Frequency vote helpers ────────────────────────────────────────────
        def _mode(values: list) -> Any:
            """Return the most common non-empty value."""
            counts: dict = defaultdict(int)
            for v in values:
                if v and v != "Unknown":
                    counts[v] += 1
            return max(counts, key=counts.get) if counts else (values[0] if values else "")

        names   = [e["client_name"] for e in emails]
        comps   = [e["company"] for e in emails]
        intents = [e["intent_type"] for e in emails]
        scores  = [e["email_score"] for e in emails]
        dates   = [e["timestamp"] for e in emails if e.get("timestamp")]

        last_date = max(dates) if dates else None
        mean_score = round(sum(scores) / len(scores)) if scores else 0

        profiles[domain] = {
            "domain":                domain,
            "client_name":           _mode(names),
            "company":               _mode(comps) or domain.split(".")[0].title(),
            "intent_type":           _mode(intents),
            "business_relevance_score": mean_score,
            "interaction_frequency": len(emails),
            "last_interaction_date": last_date,
            "_email_scores":         scores,       # retained for dormancy calc
            "_timestamps":           sorted(dates),
        }

    log.info("Aggregated %d emails → %d client profiles", len(email_records), len(profiles))
    return profiles


# ╔══════════════════════════════════════════════════════════════════════════╗
# ║  DORMANCY ANALYZER                                                       ║
# ╚══════════════════════════════════════════════════════════════════════════╝

def analyze_dormancy(profile: dict, now: datetime) -> dict:
    """
    Classify a client profile's relationship status.

    Rules
    ──────
    active     : last_interaction ≤ 60 days ago
    dormant    : 60 < last_interaction ≤ 180 days ago
    churn_risk : last_interaction > 180 days AND
                 interaction_frequency ≥ churn_min_interactions
                 (historically active client who went silent)
    inactive   : last_interaction > 180 days AND low historical frequency
                 (may never have been a real client — lower priority)

    Returns the profile dict enriched with:
      relationship_status   : str
      inactivity_gap_days   : int
      reactivation_opportunity : bool
    """
    active_threshold  = INTEL_CONFIG["active_threshold"]
    dormant_threshold = INTEL_CONFIG["dormant_threshold"]
    churn_min         = INTEL_CONFIG["churn_min_interactions"]

    last_date_str = profile.get("last_interaction_date")
    freq          = profile.get("interaction_frequency", 0)

    if not last_date_str:
        profile["relationship_status"]    = "inactive"
        profile["inactivity_gap_days"]    = 9999
        profile["reactivation_opportunity"] = False
        return profile

    # Parse ISO timestamp (may have timezone suffix)
    try:
        last_date = datetime.fromisoformat(last_date_str)
        if last_date.tzinfo is None:
            last_date = last_date.replace(tzinfo=timezone.utc)
    except ValueError:
        profile["relationship_status"]    = "inactive"
        profile["inactivity_gap_days"]    = 9999
        profile["reactivation_opportunity"] = False
        return profile

    gap_days = (now - last_date).days

    if gap_days <= active_threshold:
        status  = "active"
        reactiv = False            # currently active — no reactivation needed
    elif gap_days <= dormant_threshold:
        status  = "dormant"
        reactiv = True
    elif freq >= churn_min:
        status  = "churn_risk"    # was engaged, now gone silent
        reactiv = True
    else:
        status  = "inactive"
        reactiv = freq >= 2        # mild signal even with low frequency

    profile["relationship_status"]      = status
    profile["inactivity_gap_days"]      = gap_days
    profile["reactivation_opportunity"] = reactiv
    return profile


# ╔══════════════════════════════════════════════════════════════════════════╗
# ║  REACTIVATION RANKER                                                     ║
# ╚══════════════════════════════════════════════════════════════════════════╝

# Frequency bonus: extra points for repeat interactions
# Caps at +20 to avoid inflating scores from email noise
def _frequency_bonus(freq: int) -> int:
    return min((freq - 1) * 2, 20) if freq > 1 else 0


def compute_reactivation_priority(profile: dict) -> str:
    """
    Assign reactivation_priority: "high" | "medium" | "low".

    Priority matrix
    ────────────────
    status          score ≥ 60     score 30–59    score < 30
    ─────────────── ─────────────  ────────────── ──────────
    churn_risk      high           high           medium
    dormant         high           medium         low
    active          —  (not in outreach list)
    inactive        medium         low            low

    The frequency bonus is baked into business_relevance_score already
    via the aggregation step.
    """
    status = profile.get("relationship_status", "inactive")
    freq   = profile.get("interaction_frequency", 0)
    score  = profile.get("business_relevance_score", 0)

    # Add frequency bonus to effective score for priority only
    effective_score = min(100, score + _frequency_bonus(freq))

    if status == "active":
        return "active"           # not a reactivation target

    if status == "churn_risk":
        return "high" if effective_score >= 30 else "medium"

    if status == "dormant":
        if effective_score >= 60:
            return "high"
        elif effective_score >= 30:
            return "medium"
        else:
            return "low"

    # inactive
    if effective_score >= 60:
        return "medium"
    return "low"


# ╔══════════════════════════════════════════════════════════════════════════╗
# ║  OUTREACH LIST GENERATOR                                                 ║
# ╚══════════════════════════════════════════════════════════════════════════╝

_PRIORITY_ORDER = {"high": 0, "medium": 1, "low": 2, "active": 3}

# Suggested outreach action by status + intent
_OUTREACH_TEMPLATES: dict[tuple[str, str], str] = {
    ("churn_risk", "project"):  "Follow-up: check project status, offer continuation",
    ("churn_risk", "proposal"): "Re-send refined proposal, highlight new value",
    ("churn_risk", "invoice"):  "Payment reminder + relationship check-in",
    ("churn_risk", "support"):  "Check if issue was resolved; offer audit",
    ("churn_risk", "inquiry"):  "Re-engage: send case study / portfolio update",
    ("churn_risk", "other"):    "Reconnect: share relevant update or new offering",
    ("dormant",    "project"):  "Project reactivation: ask about next phase",
    ("dormant",    "proposal"): "Proposal follow-up: offer revised terms",
    ("dormant",    "invoice"):  "Account review + upsell opportunity",
    ("dormant",    "support"):  "Check-in: proactive support offer",
    ("dormant",    "inquiry"):  "Nurture: send relevant content / case study",
    ("dormant",    "other"):    "Light touch: share company update",
    ("inactive",   "inquiry"):  "Cold re-engagement: new intro / capability overview",
}


def generate_outreach_list(
    profiles: list[dict],
    top_n: int = 20,
    run_date: str | None = None,
) -> list[dict]:
    """
    Produce an ordered daily outreach list from all client profiles.

    Sort order: priority rank → business_relevance_score (desc)
                → inactivity_gap_days (desc — longest dormant first)

    Each row includes a suggested_action field derived from status + intent.

    Parameters
    ----------
    profiles : list[dict]  — fully enriched client profile dicts
    top_n    : int         — maximum clients to include
    run_date : str | None  — ISO date string for this list (defaults to today)

    Returns
    -------
    list[dict]  — ordered outreach records
    """
    today = run_date or datetime.now(tz=timezone.utc).strftime("%Y-%m-%d")

    # Filter to reactivation-only profiles (active clients don't need outreach)
    actionable = [
        p for p in profiles
        if p.get("reactivation_opportunity")
    ]

    # Sort: priority rank → score desc → gap desc
    actionable.sort(key=lambda p: (
        _PRIORITY_ORDER.get(p.get("reactivation_priority", "low"), 3),
        -p.get("business_relevance_score", 0),
        -p.get("inactivity_gap_days", 0),
    ))

    outreach: list[dict] = []
    for profile in actionable[:top_n]:
        status = profile.get("relationship_status", "inactive")
        intent = profile.get("intent_type", "other")
        action = _OUTREACH_TEMPLATES.get(
            (status, intent),
            _OUTREACH_TEMPLATES.get((status, "other"), "General check-in"),
        )

        outreach.append({
            "outreach_date":           today,
            "priority":                profile.get("reactivation_priority", "low"),
            "client_name":             profile.get("client_name", ""),
            "company":                 profile.get("company", ""),
            "domain":                  profile.get("domain", ""),
            "relationship_status":     status,
            "intent_type":             intent,
            "last_interaction_date":   profile.get("last_interaction_date", ""),
            "inactivity_gap_days":     profile.get("inactivity_gap_days", 0),
            "business_relevance_score": profile.get("business_relevance_score", 0),
            "interaction_frequency":   profile.get("interaction_frequency", 0),
            "suggested_action":        action,
        })

    log.info("Outreach list generated: %d clients (top %d)", len(outreach), top_n)
    return outreach


# ╔══════════════════════════════════════════════════════════════════════════╗
# ║  CRM STORE                                                               ║
# ║  SQLite schema + persistence layer                                       ║
# ╚══════════════════════════════════════════════════════════════════════════╝

class CRMStore:
    """
    Lightweight SQLite-backed CRM.

    Tables
    ──────
    clients        — one row per unique client domain (full profile)
    interactions   — one row per email (audit trail / history)
    outreach_log   — daily outreach records + action tracking
    """

    def __init__(self, db_path: str):
        self.conn = sqlite3.connect(db_path)
        self.conn.row_factory = sqlite3.Row
        self._bootstrap()

    def _bootstrap(self) -> None:
        with self.conn:
            self.conn.executescript("""
                -- ── clients ──────────────────────────────────────────────────
                CREATE TABLE IF NOT EXISTS clients (
                    domain                   TEXT PRIMARY KEY,
                    client_name              TEXT,
                    company                  TEXT,
                    intent_type              TEXT,
                    relationship_status      TEXT,
                    last_interaction_date    TEXT,
                    inactivity_gap_days      INTEGER,
                    interaction_frequency    INTEGER,
                    business_relevance_score INTEGER,
                    reactivation_opportunity INTEGER,   -- 0/1 boolean
                    reactivation_priority    TEXT,
                    updated_at               TEXT DEFAULT (datetime('now'))
                );

                -- ── interactions ──────────────────────────────────────────────
                CREATE TABLE IF NOT EXISTS interactions (
                    message_id   TEXT PRIMARY KEY,
                    domain       TEXT,
                    client_name  TEXT,
                    timestamp    TEXT,
                    subject      TEXT,
                    intent_type  TEXT,
                    email_score  INTEGER,
                    FOREIGN KEY (domain) REFERENCES clients(domain)
                );

                -- ── outreach_log ──────────────────────────────────────────────
                CREATE TABLE IF NOT EXISTS outreach_log (
                    id                     INTEGER PRIMARY KEY AUTOINCREMENT,
                    outreach_date          TEXT,
                    domain                 TEXT,
                    client_name            TEXT,
                    priority               TEXT,
                    relationship_status    TEXT,
                    suggested_action       TEXT,
                    action_taken           TEXT DEFAULT '',   -- filled manually
                    action_date            TEXT DEFAULT '',
                    FOREIGN KEY (domain) REFERENCES clients(domain)
                );

                CREATE INDEX IF NOT EXISTS idx_clients_status
                    ON clients(relationship_status);
                CREATE INDEX IF NOT EXISTS idx_clients_priority
                    ON clients(reactivation_priority);
                CREATE INDEX IF NOT EXISTS idx_interactions_domain
                    ON interactions(domain);
                CREATE INDEX IF NOT EXISTS idx_outreach_date
                    ON outreach_log(outreach_date);
            """)

    def upsert_clients(self, profiles: list[dict]) -> None:
        """Insert or replace all client profiles (upsert by domain)."""
        rows = [
            (
                p["domain"],
                p.get("client_name", ""),
                p.get("company", ""),
                p.get("intent_type", "other"),
                p.get("relationship_status", "inactive"),
                p.get("last_interaction_date", ""),
                p.get("inactivity_gap_days", 0),
                p.get("interaction_frequency", 0),
                p.get("business_relevance_score", 0),
                int(p.get("reactivation_opportunity", False)),
                p.get("reactivation_priority", "low"),
            )
            for p in profiles
        ]
        with self.conn:
            self.conn.executemany("""
                INSERT OR REPLACE INTO clients (
                    domain, client_name, company, intent_type,
                    relationship_status, last_interaction_date,
                    inactivity_gap_days, interaction_frequency,
                    business_relevance_score, reactivation_opportunity,
                    reactivation_priority, updated_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?, datetime('now'))
            """, rows)
        log.info("CRM: upserted %d client records.", len(rows))

    def insert_interactions(self, email_records: list[dict]) -> None:
        """Bulk-insert per-email interaction rows (ignore duplicates)."""
        rows = [
            (
                e.get("message_id", ""),
                e.get("domain", ""),
                e.get("client_name", ""),
                e.get("timestamp", ""),
                e.get("subject", ""),
                e.get("intent_type", "other"),
                e.get("email_score", 0),
            )
            for e in email_records
            if e.get("message_id")
        ]
        with self.conn:
            self.conn.executemany("""
                INSERT OR IGNORE INTO interactions
                    (message_id, domain, client_name, timestamp,
                     subject, intent_type, email_score)
                VALUES (?,?,?,?,?,?,?)
            """, rows)
        log.info("CRM: inserted %d interaction records.", len(rows))

    def log_outreach(self, outreach_list: list[dict]) -> None:
        """Persist today's outreach list."""
        rows = [
            (
                o["outreach_date"],
                o["domain"],
                o["client_name"],
                o["priority"],
                o["relationship_status"],
                o["suggested_action"],
            )
            for o in outreach_list
        ]
        with self.conn:
            self.conn.executemany("""
                INSERT INTO outreach_log
                    (outreach_date, domain, client_name,
                     priority, relationship_status, suggested_action)
                VALUES (?,?,?,?,?,?)
            """, rows)
        log.info("CRM: logged %d outreach records.", len(rows))

    def query_clients(
        self,
        status: str | None = None,
        priority: str | None = None,
        min_score: int = 0,
    ) -> list[dict]:
        """Flexible client query for downstream use."""
        sql  = "SELECT * FROM clients WHERE business_relevance_score >= ?"
        args: list[Any] = [min_score]
        if status:
            sql  += " AND relationship_status = ?"
            args.append(status)
        if priority:
            sql  += " AND reactivation_priority = ?"
            args.append(priority)
        sql += " ORDER BY business_relevance_score DESC"
        rows = self.conn.execute(sql, args).fetchall()
        return [dict(r) for r in rows]

    def close(self) -> None:
        self.conn.close()


# ╔══════════════════════════════════════════════════════════════════════════╗
# ║  PIPELINE ORCHESTRATOR                                                   ║
# ╚══════════════════════════════════════════════════════════════════════════╝

# Output columns for the exported profiles CSV / JSON
PROFILE_COLUMNS = [
    "domain", "client_name", "company", "intent_type",
    "relationship_status", "last_interaction_date", "inactivity_gap_days",
    "interaction_frequency", "business_relevance_score",
    "reactivation_opportunity", "reactivation_priority",
]


def _enrich_row(row: pd.Series) -> dict | None:
    """
    Transform one CSV row into an enriched email record.

    Returns None if the row should be discarded (automated sender,
    excluded domain, missing email address).

    Called once per row — no API, no DB access.
    """
    raw_sender = str(row.get("sender", ""))
    subject    = str(row.get("subject", ""))
    body       = str(row.get("cleaned_body", ""))
    timestamp  = str(row.get("timestamp", ""))
    message_id = str(row.get("message_id", ""))
    thread_id  = str(row.get("thread_id", ""))

    # ── Parse sender ──────────────────────────────────────────────────────────
    sender = parse_sender(raw_sender)
    if sender["is_automated"]:
        return None
    if sender["domain"] in INTEL_CONFIG["excluded_domains"]:
        return None
    if not sender["domain"]:
        return None

    # ── Intent + score ────────────────────────────────────────────────────────
    intent_type, intent_score = classify_intent(subject, body)
    email_score = score_email(sender, intent_type, intent_score, subject, body)

    if email_score == 0:
        return None   # drop zero-signal rows (automated that slipped through)

    return {
        "message_id":   message_id,
        "thread_id":    thread_id,
        "domain":       sender["domain"],
        "email":        sender["email"],
        "client_name":  sender["client_name"],
        "company":      sender["company"],
        "is_automated": sender["is_automated"],
        "subject":      subject,
        "timestamp":    timestamp,
        "intent_type":  intent_type,
        "email_score":  email_score,
    }


def run_intelligence_pipeline(
    input_csv:       str | None = None,
    output_json:     str | None = None,
    output_csv:      str | None = None,
    outreach_csv:    str | None = None,
    crm_db:          str | None = None,
    outreach_top_n:  int = 20,
) -> tuple[pd.DataFrame, list[dict]]:
    """
    End-to-end intelligence pipeline.

    Parameters — all optional, fall back to INTEL_CONFIG values
    ─────────────────────────────────────────────────────────────
    input_csv      : path to emails_extracted.csv from extractor pipeline
    output_json    : path for client_profiles.json
    output_csv     : path for client_profiles.csv
    outreach_csv   : path for daily_outreach.csv
    crm_db         : path for SQLite CRM database
    outreach_top_n : max clients in today's outreach list

    Returns
    ───────
    (profiles_df, outreach_list)
      profiles_df   : pd.DataFrame — all client profiles
      outreach_list : list[dict]   — today's ordered outreach list
    """
    # ── Resolve paths ─────────────────────────────────────────────────────────
    cfg = INTEL_CONFIG
    input_csv    = input_csv    or cfg["input_csv"]
    output_json  = output_json  or cfg["profiles_json"]
    output_csv   = output_csv   or cfg["profiles_csv"]
    outreach_csv = outreach_csv or cfg["outreach_csv"]
    crm_db       = crm_db       or cfg["crm_db"]

    log.info("━" * 70)
    log.info("Client Intelligence Pipeline — START")
    log.info("Input CSV : %s", input_csv)
    log.info("━" * 70)

    # ── 1. Load extracted emails ───────────────────────────────────────────────
    if not Path(input_csv).exists():
        raise FileNotFoundError(
            f"Input CSV not found: {input_csv}\n"
            "Run gmail_extractor_v2.py first to generate email data."
        )

    df_raw = pd.read_csv(input_csv, encoding="utf-8-sig")
    log.info("Loaded %d rows from %s", len(df_raw), input_csv)

    # Fill NaN with empty strings so string ops don't crash
    df_raw = df_raw.fillna("")

    # ── 2. Enrich every row (classify + score) — no API ───────────────────────
    enriched_records: list[dict] = []
    dropped = 0

    for _, row in tqdm(df_raw.iterrows(), total=len(df_raw), desc="Enriching", unit="email"):
        record = _enrich_row(row)
        if record:
            enriched_records.append(record)
        else:
            dropped += 1

    log.info(
        "Enrichment complete — kept: %d, dropped (automated/empty): %d",
        len(enriched_records), dropped,
    )

    if not enriched_records:
        log.warning("No valid records after enrichment — pipeline done.")
        return pd.DataFrame(columns=PROFILE_COLUMNS), []

    # ── 3. Aggregate into client profiles ────────────────────────────────────
    profiles_by_domain = aggregate_clients(enriched_records)

    # ── 4. Dormancy analysis ──────────────────────────────────────────────────
    now = datetime.now(tz=timezone.utc)
    for domain, profile in profiles_by_domain.items():
        profiles_by_domain[domain] = analyze_dormancy(profile, now)

    # ── 5. Reactivation priority ──────────────────────────────────────────────
    for domain, profile in profiles_by_domain.items():
        profile["reactivation_priority"] = compute_reactivation_priority(profile)

    profiles: list[dict] = list(profiles_by_domain.values())

    # ── 6. Build output DataFrame (clean columns only) ────────────────────────
    profiles_df = pd.DataFrame(profiles)[
        [c for c in PROFILE_COLUMNS if c in pd.DataFrame(profiles).columns]
    ].sort_values("business_relevance_score", ascending=False)

    # ── 7. Save profiles → CSV + JSON ────────────────────────────────────────
    profiles_df.to_csv(output_csv, index=False, encoding="utf-8-sig")
    log.info("Profiles CSV → %s  (%d clients)", output_csv, len(profiles_df))

    profiles_json_data = profiles_df.to_dict(orient="records")
    Path(output_json).write_text(
        json.dumps(profiles_json_data, indent=2, default=str),
        encoding="utf-8",
    )
    log.info("Profiles JSON → %s", output_json)

    # ── 8. Generate daily outreach list ──────────────────────────────────────
    outreach_list = generate_outreach_list(
        profiles, top_n=outreach_top_n or cfg["outreach_top_n"]
    )
    outreach_df = pd.DataFrame(outreach_list)
    if not outreach_df.empty:
        outreach_df.to_csv(outreach_csv, index=False, encoding="utf-8-sig")
        log.info("Outreach list → %s  (%d clients)", outreach_csv, len(outreach_df))

    # ── 9. Persist to CRM SQLite ──────────────────────────────────────────────
    crm = CRMStore(crm_db)
    try:
        crm.upsert_clients(profiles)
        crm.insert_interactions(enriched_records)
        if outreach_list:
            crm.log_outreach(outreach_list)
    finally:
        crm.close()

    # ── 10. Summary ───────────────────────────────────────────────────────────
    status_counts = profiles_df["relationship_status"].value_counts().to_dict()
    priority_counts = profiles_df.get("reactivation_priority", pd.Series()).value_counts().to_dict()

    log.info("━" * 70)
    log.info("Intelligence Pipeline — COMPLETE")
    log.info("  Clients profiled : %d", len(profiles))
    log.info("  Status breakdown : %s", status_counts)
    log.info("  Priority breakdown: %s", priority_counts)
    log.info("  Outreach list    : %d clients", len(outreach_list))
    log.info("━" * 70)

    return profiles_df, outreach_list


# ╔══════════════════════════════════════════════════════════════════════════╗
# ║  CONVENIENCE QUERY HELPERS                                               ║
# ╚══════════════════════════════════════════════════════════════════════════╝

def get_churn_risks(crm_db: str | None = None, min_score: int = 0) -> pd.DataFrame:
    """Return all churn-risk clients, sorted by score descending."""
    crm = CRMStore(crm_db or INTEL_CONFIG["crm_db"])
    try:
        rows = crm.query_clients(status="churn_risk", min_score=min_score)
    finally:
        crm.close()
    return pd.DataFrame(rows)


def get_high_priority_outreach(crm_db: str | None = None) -> pd.DataFrame:
    """Return all high-priority reactivation targets."""
    crm = CRMStore(crm_db or INTEL_CONFIG["crm_db"])
    try:
        rows = crm.query_clients(priority="high")
    finally:
        crm.close()
    return pd.DataFrame(rows)


def get_active_clients(crm_db: str | None = None) -> pd.DataFrame:
    """Return all currently active clients."""
    crm = CRMStore(crm_db or INTEL_CONFIG["crm_db"])
    try:
        rows = crm.query_clients(status="active")
    finally:
        crm.close()
    return pd.DataFrame(rows)


def get_client_history(domain: str, crm_db: str | None = None) -> pd.DataFrame:
    """Return full interaction history for a single client domain."""
    db = crm_db or INTEL_CONFIG["crm_db"]
    conn = sqlite3.connect(db)
    conn.row_factory = sqlite3.Row
    try:
        rows = conn.execute(
            "SELECT * FROM interactions WHERE domain = ? ORDER BY timestamp DESC",
            (domain,),
        ).fetchall()
        return pd.DataFrame([dict(r) for r in rows])
    finally:
        conn.close()


# ╔══════════════════════════════════════════════════════════════════════════╗
# ║  COLAB ENTRY POINT                                                       ║
# ╚══════════════════════════════════════════════════════════════════════════╝

if __name__ == "__main__":
    profiles_df, outreach = run_intelligence_pipeline()

    print("\n── TOP 10 CLIENT PROFILES ────────────────────────────────")
    print(profiles_df.head(10).to_string(index=False))

    print("\n── TODAY'S OUTREACH LIST (TOP 5) ─────────────────────────")
    if outreach:
        top5 = pd.DataFrame(outreach[:5])
        print(top5[[
            "priority", "client_name", "company",
            "relationship_status", "inactivity_gap_days", "suggested_action"
        ]].to_string(index=False))

    # ── Quick CRM lookups ─────────────────────────────────────────────────────
    print("\n── CHURN RISK CLIENTS ────────────────────────────────────")
    print(get_churn_risks().to_string(index=False))

    print("\n── HIGH PRIORITY REACTIVATION TARGETS ───────────────────")
    print(get_high_priority_outreach().to_string(index=False))
