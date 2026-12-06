#!/usr/bin/env python3
"""
Multithreaded, crash-safe, auto-resuming Gmail-to-Gmail migrator (v2.1).
Preserves labels, verifies destination delivery, tracks moved data volume,
and removes source emails only after confirmation.
"""

import argparse
import base64
import concurrent.futures
import datetime
import email.parser
import email.policy
import email.utils
import io
import json
import logging
import os
import random
import re
import signal
import socket
import sqlite3
import sys
import threading
import time
import traceback
from typing import Any, Callable, Optional

import httplib2
from google.auth.transport.requests import Request
from google.oauth2.credentials import Credentials
from google_auth_httplib2 import AuthorizedHttp
from google_auth_oauthlib.flow import InstalledAppFlow
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError
from googleapiclient.http import MediaIoBaseUpload

SCOPES = ["https://mail.google.com/"]

ALLOWED_SYSTEM_LABELS = {
    "INBOX",
    "SPAM",
    "TRASH",
    "UNREAD",
    "STARRED",
    "IMPORTANT",
    "SENT",
    "CATEGORY_PERSONAL",
    "CATEGORY_SOCIAL",
    "CATEGORY_PROMOTIONS",
    "CATEGORY_UPDATES",
    "CATEGORY_FORUMS",
}

RETRYABLE_HTTP_CODES = {429, 500, 502, 503, 504}
RATE_LIMIT_REASONS = {"rateLimitExceeded", "userRateLimitExceeded", "backendError"}
NETWORK_EXCEPTIONS = (
    TimeoutError,
    socket.timeout,
    socket.gaierror,
    ConnectionError,
    BrokenPipeError,
    OSError,
    httplib2.HttpLib2Error,
)

STOP_EVENT = threading.Event()


def to_ascii_safe(val: Any) -> str:
    clean = sanitize_text(val)
    clean = "".join(ch for ch in clean if 0x20 <= ord(ch) < 0x7F or ch in "\r\n\t")
    return clean.encode("ascii", errors="ignore").decode("ascii")


def sanitize_text(val: Any) -> str:
    """Convert any value (including surrogate-escaped strings) to clean UTF-8 text."""
    if val is None:
        return ""
    text = val if isinstance(val, str) else str(val)
    return text.encode("utf-8", errors="surrogateescape").decode("utf-8", errors="replace")


def handle_signal(signum, _frame):
    logging.warning("Signal %s received. Finishing active atomic steps before exiting...", signum)
    STOP_EVENT.set()


def fmt_bytes(num_bytes: int) -> str:
    val = float(num_bytes)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if val < 1024.0 or unit == "TB":
            return f"{val:.2f} {unit}"
        val /= 1024.0
    return f"{num_bytes} B"


def fmt_duration(seconds: float) -> str:
    if seconds < 0 or seconds == float("inf"):
        return "N/A"
    s = int(seconds)
    h, rem = divmod(s, 3600)
    m, sec = divmod(rem, 60)
    return f"{h:02d}:{m:02d}:{sec:02d}"


# ---------------------------------------------------------------------------
# Thread-Safe Rate Limiter & Network Outage Guard
# ---------------------------------------------------------------------------
class AdaptiveRateLimiter:
    """Token-bucket limiter with global backoff when any worker hits 429."""

    def __init__(self, rate_per_sec: float, burst: float = 4.0):
        self.rate = max(0.1, rate_per_sec)
        self.capacity = max(1.0, burst)
        self.tokens = self.capacity
        self.last_refill = time.monotonic()
        self.backoff_until = 0.0
        self._lock = threading.Lock()

    def trigger_backoff(self, seconds: float):
        with self._lock:
            target = time.monotonic() + seconds
            if target > self.backoff_until:
                self.backoff_until = target
                logging.warning("Global rate-limit cooldown engaged for %.1fs.", seconds)

    def acquire(self, cost: float = 1.0):
        while not STOP_EVENT.is_set():
            wait_s = 0.0
            with self._lock:
                now = time.monotonic()
                if now < self.backoff_until:
                    wait_s = self.backoff_until - now
                else:
                    elapsed = now - self.last_refill
                    self.tokens = min(self.capacity, self.tokens + elapsed * self.rate)
                    self.last_refill = now
                    if self.tokens >= cost:
                        self.tokens -= cost
                        return
                    wait_s = (cost - self.tokens) / self.rate
            STOP_EVENT.wait(min(wait_s, 1.0))


class NetworkGuard:
    """Pauses all workers during ISP/Wi-Fi drops and auto-resumes when online."""

    def __init__(self, probe_host: str = "gmail.googleapis.com", probe_port: int = 443, probe_interval: int = 15):
        self.probe_host = probe_host
        self.probe_port = probe_port
        self.probe_interval = probe_interval
        self._lock = threading.Lock()
        self._online_event = threading.Event()
        self._online_event.set()
        self._probing = False

    @property
    def is_paused(self) -> bool:
        return not self._online_event.is_set()

    def _can_connect(self) -> bool:
        try:
            with socket.create_connection((self.probe_host, self.probe_port), timeout=5):
                return True
        except OSError:
            return False

    def wait_if_offline(self):
        while not self._online_event.is_set() and not STOP_EVENT.is_set():
            self._online_event.wait(timeout=1.0)

    def report_network_failure(self, err: Exception):
        with self._lock:
            if self._probing:
                do_probe = False
            else:
                self._probing = True
                self._online_event.clear()
                do_probe = True

        if not do_probe:
            self.wait_if_offline()
            return

        logging.warning("Network outage detected (%s). Pausing workers until Gmail API is reachable...", sanitize_text(err))
        try:
            while not STOP_EVENT.is_set():
                if self._can_connect():
                    logging.info("Network connectivity restored. Auto-resuming migration...")
                    break
                STOP_EVENT.wait(self.probe_interval)
        finally:
            with self._lock:
                self._probing = False
                self._online_event.set()


# ---------------------------------------------------------------------------
# Thread-Safe SQLite WAL State Store
# ---------------------------------------------------------------------------
class StateDB:
    def __init__(self, path: str):
        self._lock = threading.Lock()
        self.conn = sqlite3.connect(path, timeout=60, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL;")
        self.conn.execute("PRAGMA synchronous=FULL;")
        self.conn.execute("PRAGMA busy_timeout=60000;")
        self._init_schema()

    def _init_schema(self):
        with self._lock, self.conn:
            self.conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS meta (
                    key TEXT PRIMARY KEY,
                    value TEXT
                );

                CREATE TABLE IF NOT EXISTS label_map (
                    src_label_id TEXT PRIMARY KEY,
                    src_name TEXT NOT NULL,
                    dest_label_id TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS messages (
                    src_msg_id TEXT PRIMARY KEY,
                    rfc822_msg_id TEXT,
                    dest_msg_id TEXT,
                    src_labels TEXT,
                    size_bytes INTEGER NOT NULL DEFAULT 0,
                    status TEXT NOT NULL DEFAULT 'PENDING',
                    attempts INTEGER NOT NULL DEFAULT 0,
                    last_error TEXT,
                    updated_at REAL NOT NULL,
                    completed_at REAL
                );

                CREATE TABLE IF NOT EXISTS label_stats (
                    label_name TEXT PRIMARY KEY,
                    moved_count INTEGER NOT NULL DEFAULT 0,
                    moved_bytes INTEGER NOT NULL DEFAULT 0
                );

                CREATE INDEX IF NOT EXISTS idx_messages_status ON messages(status);
                """
            )
            cols = {r["name"] for r in self.conn.execute("PRAGMA table_info(messages)").fetchall()}
            if "size_bytes" not in cols:
                self.conn.execute("ALTER TABLE messages ADD COLUMN size_bytes INTEGER NOT NULL DEFAULT 0")
            if "completed_at" not in cols:
                self.conn.execute("ALTER TABLE messages ADD COLUMN completed_at REAL")

    def get_meta(self, key: str, default: Optional[str] = None) -> Optional[str]:
        with self._lock:
            row = self.conn.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
            return row["value"] if row else default

    def set_meta(self, key: str, value: Optional[str]):
        with self._lock, self.conn:
            if value is None:
                self.conn.execute("DELETE FROM meta WHERE key = ?", (key,))
            else:
                self.conn.execute(
                    "INSERT INTO meta(key, value) VALUES (?, ?) "
                    "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    (key, value),
                )

    def save_label_mapping(self, src_id: str, src_name: str, dest_id: str):
        with self._lock, self.conn:
            self.conn.execute(
                "INSERT INTO label_map(src_label_id, src_name, dest_label_id) VALUES (?, ?, ?) "
                "ON CONFLICT(src_label_id) DO UPDATE SET src_name=excluded.src_name, dest_label_id=excluded.dest_label_id",
                (src_id, sanitize_text(src_name), dest_id),
            )

    def get_label_maps(self) -> tuple[dict[str, str], dict[str, str]]:
        with self._lock:
            rows = self.conn.execute("SELECT src_label_id, src_name, dest_label_id FROM label_map").fetchall()
            id_map = {r["src_label_id"]: r["dest_label_id"] for r in rows}
            name_map = {r["src_label_id"]: r["src_name"] for r in rows}
            return id_map, name_map

    def checkpoint_discovered_page(self, msg_ids: list[str], next_page_token: Optional[str]):
        now = time.time()
        with self._lock, self.conn:
            self.conn.executemany(
                "INSERT OR IGNORE INTO messages(src_msg_id, status, updated_at) VALUES (?, 'PENDING', ?)",
                [(mid, now) for mid in msg_ids],
            )
            if next_page_token:
                self.conn.execute(
                    "INSERT INTO meta(key, value) VALUES ('next_page_token', ?) "
                    "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    (next_page_token,),
                )
            else:
                self.conn.execute("DELETE FROM meta WHERE key = 'next_page_token'")
                self.conn.execute(
                    "INSERT INTO meta(key, value) VALUES ('discovery_complete', '1') "
                    "ON CONFLICT(key) DO UPDATE SET value = '1'"
                )

    def update_message(
        self,
        src_msg_id: str,
        status: str,
        *,
        rfc822_msg_id: Optional[str] = None,
        dest_msg_id: Optional[str] = None,
        src_labels: Optional[list[str]] = None,
        size_bytes: Optional[int] = None,
        last_error: Optional[str] = None,
        clear_error: bool = False,
        inc_attempts: bool = False,
        label_names_for_completion: Optional[list[str]] = None,
    ):
        now = time.time()
        fields = ["status = ?", "updated_at = ?"]
        params: list[Any] = [status, now]

        if rfc822_msg_id is not None:
            fields.append("rfc822_msg_id = ?")
            params.append(sanitize_text(rfc822_msg_id))
        if dest_msg_id is not None:
            fields.append("dest_msg_id = ?")
            params.append(sanitize_text(dest_msg_id))
        if src_labels is not None:
            fields.append("src_labels = ?")
            params.append(json.dumps([sanitize_text(x) for x in src_labels]))
        if size_bytes is not None:
            fields.append("size_bytes = ?")
            params.append(size_bytes)
        if clear_error:
            fields.append("last_error = NULL")
        elif last_error is not None:
            fields.append("last_error = ?")
            params.append(sanitize_text(last_error))
        if inc_attempts:
            fields.append("attempts = attempts + 1")
        if status == "DELETED":
            fields.append("completed_at = ?")
            params.append(now)

        params.append(src_msg_id)
        with self._lock, self.conn:
            self.conn.execute(f"UPDATE messages SET {', '.join(fields)} WHERE src_msg_id = ?", params)
            if status == "DELETED" and label_names_for_completion is not None:
                msg_bytes = size_bytes or 0
                if msg_bytes == 0:
                    r = self.conn.execute("SELECT size_bytes FROM messages WHERE src_msg_id = ?", (src_msg_id,)).fetchone()
                    msg_bytes = r["size_bytes"] if r else 0
                for lname in sorted({sanitize_text(x) for x in label_names_for_completion}):
                    self.conn.execute(
                        "INSERT INTO label_stats(label_name, moved_count, moved_bytes) VALUES (?, 1, ?) "
                        "ON CONFLICT(label_name) DO UPDATE SET "
                        "moved_count = moved_count + 1, moved_bytes = moved_bytes + excluded.moved_bytes",
                        (lname, msg_bytes),
                    )

    def fetch_work(self, limit: int, exclude_ids: set[str]) -> list[dict[str, Any]]:
        with self._lock:
            if exclude_ids:
                placeholders = ",".join("?" for _ in exclude_ids)
                sql = f"""
                    SELECT * FROM messages
                    WHERE status IN ('VERIFIED', 'UPLOADED', 'UPLOADING', 'PENDING')
                      AND src_msg_id NOT IN ({placeholders})
                    ORDER BY CASE status
                        WHEN 'VERIFIED' THEN 1
                        WHEN 'UPLOADED' THEN 2
                        WHEN 'UPLOADING' THEN 3
                        ELSE 4
                    END, rowid ASC
                    LIMIT ?
                """
                params = list(exclude_ids) + [limit]
            else:
                sql = """
                    SELECT * FROM messages
                    WHERE status IN ('VERIFIED', 'UPLOADED', 'UPLOADING', 'PENDING')
                    ORDER BY CASE status
                        WHEN 'VERIFIED' THEN 1
                        WHEN 'UPLOADED' THEN 2
                        WHEN 'UPLOADING' THEN 3
                        ELSE 4
                    END, rowid ASC
                    LIMIT ?
                """
                params = [limit]
            rows = self.conn.execute(sql, params).fetchall()
            return [dict(r) for r in rows]

    def requeue_failed(self, max_attempts: Optional[int] = None) -> int:
        with self._lock, self.conn:
            extra = "AND attempts < ?" if max_attempts is not None else ""
            params: list[Any] = [time.time()]
            if max_attempts is not None:
                params.append(max_attempts)
            cur = self.conn.execute(
                f"""
                UPDATE messages
                SET status = CASE
                    WHEN dest_msg_id IS NOT NULL THEN 'UPLOADED'
                    WHEN rfc822_msg_id IS NOT NULL THEN 'UPLOADING'
                    ELSE 'PENDING'
                END,
                last_error = NULL,
                updated_at = ?
                WHERE status = 'FAILED' {extra}
                """,
                params,
            )
            return cur.rowcount

    def get_stats(self) -> dict[str, Any]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT status, COUNT(*) AS cnt, COALESCE(SUM(size_bytes), 0) AS total_bytes "
                "FROM messages GROUP BY status"
            ).fetchall()
            counts = {r["status"]: r["cnt"] for r in rows}
            bytes_by_status = {r["status"]: r["total_bytes"] for r in rows}

            top_labels = self.conn.execute(
                "SELECT label_name, moved_count, moved_bytes FROM label_stats "
                "ORDER BY moved_count DESC, moved_bytes DESC LIMIT 15"
            ).fetchall()

            recent_errors = self.conn.execute(
                "SELECT src_msg_id, attempts, last_error FROM messages "
                "WHERE status = 'FAILED' ORDER BY updated_at DESC LIMIT 5"
            ).fetchall()

            return {
                "counts": counts,
                "bytes_by_status": bytes_by_status,
                "total_messages": sum(counts.values()),
                "moved_messages": counts.get("DELETED", 0),
                "moved_bytes": bytes_by_status.get("DELETED", 0),
                "remaining_messages": sum(counts.get(s, 0) for s in ("PENDING", "UPLOADING", "UPLOADED", "VERIFIED")),
                "failed_messages": counts.get("FAILED", 0),
                "skipped_messages": counts.get("SKIPPED", 0),
                "top_labels": [dict(r) for r in top_labels],
                "recent_errors": [dict(r) for r in recent_errors],
            }

    def close(self):
        with self._lock:
            self.conn.close()


# ---------------------------------------------------------------------------
# Thread-Safe OAuth Token Manager & Per-Thread Gmail Service Pool
# ---------------------------------------------------------------------------
class GmailAccountPool:
    """Manages OAuth refresh safely across threads and builds thread-local Gmail clients."""

    def __init__(self, name: str, credentials_file: str, token_file: str, timeout: int = 60, allow_interactive: bool = True):
        self.name = name
        self.credentials_file = credentials_file
        self.token_file = token_file
        self.timeout = timeout
        self._token_lock = threading.Lock()
        self._local = threading.local()
        self.creds = self._load_or_auth(allow_interactive)

    def _load_or_auth(self, allow_interactive: bool) -> Credentials:
        creds = None
        if os.path.exists(self.token_file):
            creds = Credentials.from_authorized_user_file(self.token_file, SCOPES)

        if not creds or not creds.valid:
            if creds and creds.expired and creds.refresh_token:
                logging.info("[%s] Refreshing OAuth token...", self.name)
                creds.refresh(Request())
            else:
                if not allow_interactive:
                    raise RuntimeError(
                        f"[{self.name}] Missing valid token at {self.token_file}. "
                        "Run once interactively with --auth-only first."
                    )
                logging.info("[%s] Opening browser for OAuth login (%s account)...", self.name, self.name.upper())
                flow = InstalledAppFlow.from_client_secrets_file(self.credentials_file, SCOPES)
                creds = flow.run_local_server(port=0)
            self._save_token_atomic(creds)
        return creds

    def _save_token_atomic(self, creds: Credentials):
        tmp = f"{self.token_file}.tmp.{os.getpid()}"
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(creds.to_json())
        os.chmod(tmp, 0o600)
        os.replace(tmp, self.token_file)

    def ensure_fresh_token(self):
        with self._token_lock:
            expiry = self.creds.expiry
            needs_refresh = self.creds.expired
            if expiry is not None and not needs_refresh:
                now = datetime.datetime.now(expiry.tzinfo) if expiry.tzinfo else datetime.datetime.utcnow()
                if (expiry - now).total_seconds() < 300:
                    needs_refresh = True
            if needs_refresh and self.creds.refresh_token:
                logging.info("[%s] Proactively refreshing OAuth token...", self.name)
                self.creds.refresh(Request())
                self._save_token_atomic(self.creds)

    def get_service(self):
        self.ensure_fresh_token()
        svc = getattr(self._local, "service", None)
        if svc is None:
            http = httplib2.Http(timeout=self.timeout)
            authed_http = AuthorizedHttp(self.creds, http=http)
            svc = build("gmail", "v1", http=authed_http, cache_discovery=False)
            self._local.service = svc
        return svc

    def reset_thread_service(self):
        self._local.service = None


# ---------------------------------------------------------------------------
# Retry & Activity Tracking Helpers
# ---------------------------------------------------------------------------
class ActivityTracker:
    def __init__(self):
        self._lock = threading.Lock()
        self.last_progress = time.monotonic()
        self.session_moved = 0
        self.session_bytes = 0
        self.session_start = time.monotonic()

    def touch(self):
        with self._lock:
            self.last_progress = time.monotonic()

    def record_moved(self, size_bytes: int):
        with self._lock:
            self.last_progress = time.monotonic()
            self.session_moved += 1
            self.session_bytes += size_bytes

    def snapshot(self) -> tuple[float, int, int, float]:
        with self._lock:
            return self.last_progress, self.session_moved, self.session_bytes, time.monotonic() - self.session_start


def call_with_retry(
    fn: Callable[[], Any],
    limiter: AdaptiveRateLimiter,
    net_guard: NetworkGuard,
    account_pool: Optional[GmailAccountPool] = None,
    max_retries: int = 6,
    base_delay: float = 1.5,
) -> Any:
    for attempt in range(max_retries + 1):
        net_guard.wait_if_offline()
        if STOP_EVENT.is_set():
            raise InterruptedError("Shutdown requested")
        try:
            return fn()
        except HttpError as exc:
            status = exc.resp.status if exc.resp else None
            reason = ""
            try:
                err_data = json.loads(exc.content.decode("utf-8", errors="replace"))
                reason = err_data.get("error", {}).get("errors", [{}])[0].get("reason", "")
            except Exception:
                pass

            is_rate_limit = status == 429 or (status == 403 and reason in RATE_LIMIT_REASONS)
            retryable = is_rate_limit or status in RETRYABLE_HTTP_CODES
            if not retryable or attempt == max_retries:
                raise

            sleep_s = min(60.0, base_delay * (2**attempt)) + random.uniform(0, 1.5)
            if is_rate_limit:
                limiter.trigger_backoff(min(sleep_s, 15.0))
            logging.warning("Transient HTTP %s (%s). Retrying in %.1fs...", status, reason, sleep_s)
            STOP_EVENT.wait(sleep_s)
        except NETWORK_EXCEPTIONS as exc:
            if account_pool:
                account_pool.reset_thread_service()
            if attempt >= 2:
                net_guard.report_network_failure(exc)
            if attempt == max_retries:
                raise
            sleep_s = min(30.0, base_delay * (2**attempt)) + random.uniform(0, 1.0)
            logging.warning("Network/timeout error (%s). Retrying in %.1fs...", sanitize_text(exc), sleep_s)
            STOP_EVENT.wait(sleep_s)


# ---------------------------------------------------------------------------
# Status & Moved-Data Summary Writer
# ---------------------------------------------------------------------------
class StatusReporter:
    def __init__(
        self,
        db: StateDB,
        tracker: ActivityTracker,
        src_email: str,
        dst_email: str,
        delete_mode: str,
        status_file: str,
        summary_log: str,
    ):
        self.db = db
        self.tracker = tracker
        self.src_email = src_email
        self.dst_email = dst_email
        self.delete_mode = delete_mode
        self.status_file = status_file
        self.summary_log = summary_log
        self._lock = threading.Lock()

    def write(self, final: bool = False):
        with self._lock:
            stats = self.db.get_stats()
            _, sess_moved, sess_bytes, elapsed = self.tracker.snapshot()

            rate_mpm = (sess_moved / elapsed * 60.0) if elapsed > 1 else 0.0
            rate_mbpm = (sess_bytes / (1024 * 1024) / elapsed * 60.0) if elapsed > 1 else 0.0
            remaining = stats["remaining_messages"]
            eta_s = (remaining / (sess_moved / elapsed)) if sess_moved > 0 and elapsed > 0 else float("inf")

            total = stats["total_messages"]
            moved = stats["moved_messages"]
            pct = (moved / total * 100.0) if total > 0 else 0.0
            now_str = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")

            lines = [
                f"=== Gmail Migration Status ({'FINAL' if final else 'LIVE'}) ===",
                f"Updated        : {now_str}",
                f"Route          : {self.src_email} -> {self.dst_email} (delete_mode={self.delete_mode})",
                f"Progress       : {moved:,} / {total:,} moved ({pct:.2f}%) | Remaining: {remaining:,}",
                f"Queue Breakdown: {json.dumps(stats['counts'], sort_keys=True)}",
                f"Data Moved     : {fmt_bytes(stats['moved_bytes'])} total | {fmt_bytes(sess_bytes)} this session ({sess_moved:,} msgs)",
                f"Throughput     : {rate_mpm:.1f} msgs/min | {rate_mbpm:.2f} MB/min | Session: {fmt_duration(elapsed)} | ETA: {fmt_duration(eta_s)}",
                "",
                "Top Migrated Labels (Cumulative):",
            ]

            if stats["top_labels"]:
                for lbl in stats["top_labels"]:
                    clean_lbl = sanitize_text(lbl["label_name"])
                    lines.append(
                        f"  - {clean_lbl:<35} {lbl['moved_count']:>8,} msgs   {fmt_bytes(lbl['moved_bytes']):>10}"
                    )
            else:
                lines.append("  (none yet)")

            if stats["recent_errors"]:
                lines.append("")
                lines.append("Recent Failed Messages (latest 5):")
                for err in stats["recent_errors"]:
                    msg_err = sanitize_text(err["last_error"]).replace("\n", " ")[:120]
                    lines.append(f"  - {err['src_msg_id']} (attempts={err['attempts']}): {msg_err}")

            report_text = sanitize_text("\n".join(lines) + "\n")

            tmp = f"{self.status_file}.tmp.{os.getpid()}"
            with open(tmp, "w", encoding="utf-8", errors="replace") as f:
                f.write(report_text)
            os.replace(tmp, self.status_file)

            summary_line = sanitize_text(
                f"[{now_str}] {'FINAL' if final else 'STATUS'} | "
                f"moved={moved}/{total} ({pct:.2f}%) | rem={remaining} | failed={stats['failed_messages']} | "
                f"data_total={fmt_bytes(stats['moved_bytes'])} | data_session={fmt_bytes(sess_bytes)} | "
                f"rate={rate_mpm:.1f} msgs/m ({rate_mbpm:.2f} MB/m) | eta={fmt_duration(eta_s)}\n"
            )
            with open(self.summary_log, "a", encoding="utf-8", errors="replace") as f:
                f.write(summary_line)
            logging.info(summary_line.strip())


# ---------------------------------------------------------------------------
# Migration Core Logic
# ---------------------------------------------------------------------------
def sync_labels(
    src: GmailAccountPool,
    dst: GmailAccountPool,
    db: StateDB,
    limiter: AdaptiveRateLimiter,
    net_guard: NetworkGuard,
    dry_run: bool,
) -> tuple[dict[str, str], dict[str, str]]:
    logging.info("Syncing labels from source to destination...")
    src_labels = call_with_retry(
        lambda: src.get_service().users().labels().list(userId="me").execute(), limiter, net_guard, src
    ).get("labels", [])
    dst_labels = call_with_retry(
        lambda: dst.get_service().users().labels().list(userId="me").execute(), limiter, net_guard, dst
    ).get("labels", [])

    dst_by_name_lower = {lbl["name"].lower(): lbl for lbl in dst_labels if lbl.get("type") == "user"}
    user_src_labels = [lbl for lbl in src_labels if lbl.get("type") == "user"]
    user_src_labels.sort(key=lambda lbl: (lbl["name"].count("/"), lbl["name"].lower()))

    for lbl in user_src_labels:
        src_id = lbl["id"]
        name = lbl["name"]
        existing = dst_by_name_lower.get(name.lower())
        if existing:
            db.save_label_mapping(src_id, name, existing["id"])
            continue

        if dry_run:
            logging.info("[DRY-RUN] Would create destination label: %s", sanitize_text(name))
            db.save_label_mapping(src_id, name, f"DRYRUN_{src_id}")
            continue

        full_lbl = call_with_retry(
            lambda lid=src_id: src.get_service().users().labels().get(userId="me", id=lid).execute(),
            limiter,
            net_guard,
            src,
        )
        body: dict[str, Any] = {
            "name": name,
            "labelListVisibility": full_lbl.get("labelListVisibility", "labelShow"),
            "messageListVisibility": full_lbl.get("messageListVisibility", "show"),
        }
        if "color" in full_lbl:
            body["color"] = full_lbl["color"]

        try:
            created = call_with_retry(
                lambda b=body: dst.get_service().users().labels().create(userId="me", body=b).execute(),
                limiter,
                net_guard,
                dst,
            )
        except HttpError as exc:
            if exc.resp.status == 400 and "color" in body:
                body.pop("color", None)
                created = call_with_retry(
                    lambda b=body: dst.get_service().users().labels().create(userId="me", body=b).execute(),
                    limiter,
                    net_guard,
                    dst,
                )
            else:
                raise

        dst_by_name_lower[name.lower()] = created
        db.save_label_mapping(src_id, name, created["id"])
        logging.info("Created destination label: %s -> %s", sanitize_text(name), created["id"])

    return db.get_label_maps()


def discover_messages(
    src: GmailAccountPool,
    db: StateDB,
    limiter: AdaptiveRateLimiter,
    net_guard: NetworkGuard,
    tracker: ActivityTracker,
    query: str,
    include_spam_trash: bool,
):
    if db.get_meta("discovery_complete") == "1":
        logging.info("Discovery already completed in previous run; resuming directly from SQLite queue.")
        return

    page_token = db.get_meta("next_page_token")
    total_discovered = 0
    logging.info("Discovering source messages (query=%r, resuming_token=%s)...", query, bool(page_token))

    while not STOP_EVENT.is_set():
        limiter.acquire(0.5)
        resp = call_with_retry(
            lambda pt=page_token: src.get_service()
            .users()
            .messages()
            .list(
                userId="me",
                q=query,
                includeSpamTrash=include_spam_trash,
                maxResults=500,
                pageToken=pt,
            )
            .execute(),
            limiter,
            net_guard,
            src,
        )
        msg_ids = [m["id"] for m in resp.get("messages", [])]
        next_token = resp.get("nextPageToken")

        db.checkpoint_discovered_page(msg_ids, next_token)
        tracker.touch()
        total_discovered += len(msg_ids)
        logging.info("Checkpointed %d messages (session discovered: %d)", len(msg_ids), total_discovered)

        if not next_token:
            break
        page_token = next_token


def map_labels(src_label_ids: list[str], label_id_map: dict[str, str]) -> list[str]:
    mapped = []
    for lid in src_label_ids:
        if lid in ALLOWED_SYSTEM_LABELS:
            mapped.append(lid)
        elif lid in label_id_map:
            mapped.append(label_id_map[lid])
    return sorted(set(mapped))


def resolve_label_names(src_label_ids: list[str], label_name_map: dict[str, str]) -> list[str]:
    names = []
    for lid in src_label_ids:
        if lid in label_name_map:
            names.append(label_name_map[lid])
        elif lid in ("INBOX", "SENT", "STARRED", "SPAM", "TRASH"):
            names.append(f"[{lid}]")
    return names or ["[Archive/All Mail]"]


def extract_rfc822_message_id(raw_bytes: bytes) -> str:
    msg = email.parser.BytesParser(policy=email.policy.compat32).parsebytes(raw_bytes)
    raw_id = sanitize_text((msg.get("Message-ID") or "").strip())
    return raw_id.encode("ascii", errors="ignore").decode("ascii").strip()


def ensure_date_header(raw_bytes: bytes) -> bytes:
    """If a raw RFC 2822 message lacks a Date header, synthesize one from Received headers."""
    msg = email.parser.BytesParser(policy=email.policy.compat32).parsebytes(raw_bytes)
    if (msg.get("Date") or "").strip():
        return raw_bytes

    received_headers = msg.get_all("Received") or []
    parsed_dts: list[datetime.datetime] = []
    for rcv in reversed(received_headers):
        clean_rcv = re.sub(r"\s*\([^)]*\)", "", sanitize_text(rcv))
        date_part = clean_rcv.rsplit(";", 1)[-1].strip() if ";" in clean_rcv else clean_rcv.strip()
        try:
            dt = email.utils.parsedate_to_datetime(date_part)
        except Exception:
            dt = None
        if dt is not None:
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=datetime.timezone.utc)
            parsed_dts.append(dt)

    if not parsed_dts:
        return raw_bytes

    oldest_dt = min(parsed_dts)
    date_str = email.utils.format_datetime(oldest_dt)
    header_end = raw_bytes.find(b"\r\n\r\n")
    sep = b"\r\n"
    if header_end == -1:
        header_end = raw_bytes.find(b"\n\n")
        sep = b"\n"
    if header_end == -1:
        return raw_bytes

    date_line = f"Date: {date_str}".encode("ascii", errors="replace") + sep
    return raw_bytes[:header_end] + sep + date_line + raw_bytes[header_end:]


def find_existing_in_destination(
    dst: GmailAccountPool, rfc822_msg_id: str, limiter: AdaptiveRateLimiter, net_guard: NetworkGuard
) -> Optional[str]:
    cleaned = to_ascii_safe(rfc822_msg_id).strip().strip("<>").replace('"', "")
    if not cleaned or " " in cleaned:
        return None
    resp = call_with_retry(
        lambda: dst.get_service()
        .users()
        .messages()
        .list(userId="me", q=f"rfc822msgid:{cleaned}", includeSpamTrash=True, maxResults=5)
        .execute(),
        limiter,
        net_guard,
        dst,
    )
    matches = resp.get("messages", [])
    return matches[0]["id"] if matches else None


def upload_message(
    dst: GmailAccountPool,
    raw_bytes: bytes,
    target_labels: list[str],
    limiter: AdaptiveRateLimiter,
    net_guard: NetworkGuard,
) -> str:
    prepared_bytes = ensure_date_header(raw_bytes)

    def _do_insert():
        media = MediaIoBaseUpload(
            io.BytesIO(prepared_bytes),
            mimetype="message/rfc822",
            resumable=True,
        )
        body = {"labelIds": target_labels} if target_labels else {}
        return (
            dst.get_service()
            .users()
            .messages()
            .insert(
                userId="me",
                body=body,
                media_body=media,
                internalDateSource="dateHeader",
            )
            .execute(num_retries=3)
        )

    result = call_with_retry(_do_insert, limiter, net_guard, dst)
    return result["id"]


def verify_destination_message(
    dst: GmailAccountPool,
    dest_msg_id: str,
    expected_rfc822_id: str,
    expected_labels: list[str],
    limiter: AdaptiveRateLimiter,
    net_guard: NetworkGuard,
) -> None:
    meta = call_with_retry(
        lambda: dst.get_service()
        .users()
        .messages()
        .get(userId="me", id=dest_msg_id, format="metadata", metadataHeaders=["Message-ID"])
        .execute(),
        limiter,
        net_guard,
        dst,
    )

    if meta.get("id") != dest_msg_id:
        raise RuntimeError(f"Destination ID mismatch: expected {dest_msg_id}, got {meta.get('id')}")

    if expected_rfc822_id:
        dst_headers = {h["name"].lower(): to_ascii_safe(h["value"]).strip() for h in meta.get("payload", {}).get("headers", [])}
        dst_rfc_id = dst_headers.get("message-id", "")
        if dst_rfc_id and dst_rfc_id.lower() != sanitize_text(expected_rfc822_id).lower():
            logging.warning(
                "Message-ID normalized by destination (%s): source=%s dest=%s",
                dest_msg_id,
                sanitize_text(expected_rfc822_id),
                dst_rfc_id,
            )

    actual_labels = set(meta.get("labelIds", []))
    missing_labels = [lid for lid in expected_labels if lid not in actual_labels]

    if missing_labels:
        call_with_retry(
            lambda: dst.get_service()
            .users()
            .messages()
            .modify(userId="me", id=dest_msg_id, body={"addLabelIds": missing_labels})
            .execute(),
            limiter,
            net_guard,
            dst,
        )
        recheck = call_with_retry(
            lambda: dst.get_service().users().messages().get(userId="me", id=dest_msg_id, format="minimal").execute(),
            limiter,
            net_guard,
            dst,
        )
        still_missing = [lid for lid in expected_labels if lid not in set(recheck.get("labelIds", []))]
        if still_missing:
            raise RuntimeError(f"Destination labels missing after modify: {still_missing}")


def delete_source_message(
    src: GmailAccountPool,
    src_msg_id: str,
    delete_mode: str,
    limiter: AdaptiveRateLimiter,
    net_guard: NetworkGuard,
) -> None:
    if delete_mode == "none":
        return
    try:
        if delete_mode == "trash":
            call_with_retry(
                lambda: src.get_service().users().messages().trash(userId="me", id=src_msg_id).execute(),
                limiter,
                net_guard,
                src,
            )
        elif delete_mode == "permanent":
            call_with_retry(
                lambda: src.get_service().users().messages().delete(userId="me", id=src_msg_id).execute(),
                limiter,
                net_guard,
                src,
            )
    except HttpError as exc:
        if exc.resp.status == 404:
            return
        raise


def process_message(
    row: dict[str, Any],
    src: GmailAccountPool,
    dst: GmailAccountPool,
    db: StateDB,
    label_id_map: dict[str, str],
    label_name_map: dict[str, str],
    limiter: AdaptiveRateLimiter,
    net_guard: NetworkGuard,
    tracker: ActivityTracker,
    delete_mode: str,
    dry_run: bool,
):
    src_msg_id = row["src_msg_id"]
    status = row["status"]
    rfc822_msg_id = sanitize_text(row["rfc822_msg_id"] or "")
    dest_msg_id = row["dest_msg_id"]
    size_bytes = int(row.get("size_bytes") or 0)
    src_labels: list[str] = json.loads(row["src_labels"]) if row["src_labels"] else []

    limiter.acquire(1.0)
    if STOP_EVENT.is_set():
        return

    # Step 1: Fetch raw RFC 2822 message & upload (PENDING / UPLOADING)
    if status in ("PENDING", "UPLOADING"):
        try:
            src_msg = call_with_retry(
                lambda: src.get_service().users().messages().get(userId="me", id=src_msg_id, format="raw").execute(),
                limiter,
                net_guard,
                src,
            )
        except HttpError as exc:
            if exc.resp.status == 404:
                db.update_message(src_msg_id, "SKIPPED", last_error="Source message not found (404)")
                tracker.touch()
                return
            raise

        src_labels = src_msg.get("labelIds", [])
        if "DRAFT" in src_labels:
            db.update_message(src_msg_id, "SKIPPED", src_labels=src_labels, last_error="Draft excluded")
            tracker.touch()
            return

        raw_str = src_msg["raw"]
        raw_bytes = base64.urlsafe_b64decode(raw_str + "=" * (-len(raw_str) % 4))
        size_bytes = len(raw_bytes)
        rfc822_msg_id = extract_rfc822_message_id(raw_bytes)
        target_labels = map_labels(src_labels, label_id_map)

        if dry_run:
            db.update_message(
                src_msg_id,
                "SKIPPED",
                rfc822_msg_id=rfc822_msg_id,
                src_labels=src_labels,
                size_bytes=size_bytes,
                last_error="Dry run",
            )
            tracker.touch()
            return

        if status == "UPLOADING" and rfc822_msg_id:
            existing_dest_id = find_existing_in_destination(dst, rfc822_msg_id, limiter, net_guard)
            if existing_dest_id:
                logging.info("Crash recovery: %s already exists in destination as %s", src_msg_id, existing_dest_id)
                dest_msg_id = existing_dest_id
                db.update_message(
                    src_msg_id,
                    "UPLOADED",
                    rfc822_msg_id=rfc822_msg_id,
                    dest_msg_id=dest_msg_id,
                    src_labels=src_labels,
                    size_bytes=size_bytes,
                )
                status = "UPLOADED"

        if status in ("PENDING", "UPLOADING"):
            db.update_message(
                src_msg_id,
                "UPLOADING",
                rfc822_msg_id=rfc822_msg_id,
                src_labels=src_labels,
                size_bytes=size_bytes,
                inc_attempts=True,
            )
            dest_msg_id = upload_message(dst, raw_bytes, target_labels, limiter, net_guard)
            db.update_message(src_msg_id, "UPLOADED", dest_msg_id=dest_msg_id, size_bytes=size_bytes)
            status = "UPLOADED"
            tracker.touch()

    target_labels = map_labels(src_labels, label_id_map)

    # Step 2: Verify email landed in destination with matching ID & labels
    if status == "UPLOADED":
        if not dest_msg_id:
            raise RuntimeError("Missing dest_msg_id in UPLOADED state")
        verify_destination_message(dst, dest_msg_id, rfc822_msg_id, target_labels, limiter, net_guard)
        db.update_message(src_msg_id, "VERIFIED")
        status = "VERIFIED"
        tracker.touch()

    # Step 3: Delete/trash from source only after destination confirmation
    if status == "VERIFIED":
        delete_source_message(src, src_msg_id, delete_mode, limiter, net_guard)
        label_names = resolve_label_names(src_labels, label_name_map)
        db.update_message(
            src_msg_id,
            "DELETED",
            size_bytes=size_bytes,
            clear_error=True,
            label_names_for_completion=label_names,
        )
        tracker.record_moved(size_bytes)


# ---------------------------------------------------------------------------
# Background Watchdog & Periodic Status Thread
# ---------------------------------------------------------------------------
def start_background_monitors(
    reporter: StatusReporter,
    tracker: ActivityTracker,
    net_guard: NetworkGuard,
    status_interval: int,
    stall_timeout: int,
):
    def _monitor_loop():
        next_status = time.monotonic() + status_interval
        while not STOP_EVENT.is_set():
            STOP_EVENT.wait(timeout=5.0)
            if STOP_EVENT.is_set():
                break

            now = time.monotonic()
            if now >= next_status:
                try:
                    reporter.write(final=False)
                except Exception as exc:
                    logging.warning("Status report write error: %s", sanitize_text(exc))
                next_status = now + status_interval

            if stall_timeout > 0 and not net_guard.is_paused:
                last_progress, _, _, _ = tracker.snapshot()
                idle_for = now - last_progress
                if idle_for > stall_timeout:
                    logging.critical(
                        "WATCHDOG: No progress for %.0fs (limit %ds). Dumping threads and exiting (code 2) for auto-restart.",
                        idle_for,
                        stall_timeout,
                    )
                    for tid, frame in sys._current_frames().items():
                        logging.critical("--- Thread %s ---\n%s", tid, sanitize_text("".join(traceback.format_stack(frame))))
                    os._exit(2)

    t = threading.Thread(target=_monitor_loop, name="monitor-watchdog", daemon=True)
    t.start()
    return t


# ---------------------------------------------------------------------------
# Entry Point
# ---------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser(description="Multithreaded, crash-safe, auto-resuming Gmail migrator")
    parser.add_argument("--credentials", default="credentials.json", help="Google OAuth Desktop client JSON")
    parser.add_argument("--source-token", default="token_source.json", help="OAuth token path for source Gmail")
    parser.add_argument("--dest-token", default="token_dest.json", help="OAuth token path for destination Gmail")
    parser.add_argument("--db", default="migration_state.db", help="SQLite checkpoint database path")
    parser.add_argument("--status-file", default="migration_status.txt", help="Live status dashboard output file")
    parser.add_argument("--summary-log", default="migration_summary.log", help="Append-only summary audit log")
    parser.add_argument("--log-file", default="migration.log", help="Detailed log file path")
    parser.add_argument("--query", default="", help="Optional Gmail search filter (e.g. 'label:Test')")
    parser.add_argument("--include-spam-trash", action="store_true", help="Include Spam and Trash in discovery")
    parser.add_argument(
        "--delete-mode",
        choices=["trash", "permanent", "none"],
        default="trash",
        help="Source cleanup after verification (default: trash)",
    )
    parser.add_argument("--workers", type=int, default=4, help="Concurrent worker threads (default: 4; recommended 3-6)")
    parser.add_argument("--rate", type=float, default=4.0, help="Target emails/sec across all workers (default: 4.0)")
    parser.add_argument("--timeout", type=int, default=60, help="HTTP socket timeout in seconds (default: 60)")
    parser.add_argument("--status-interval", type=int, default=30, help="Seconds between status updates (default: 30)")
    parser.add_argument("--stall-timeout", type=int, default=300, help="Watchdog exit timeout if hung (default: 300s)")
    parser.add_argument("--auto-retry-passes", type=int, default=3, help="Auto-retry passes for FAILED msgs (default: 3)")
    parser.add_argument("--retry-cooldown", type=int, default=30, help="Cooldown seconds before retry pass (default: 30)")
    parser.add_argument("--retry-failed", action="store_true", help="Re-queue all previously FAILED messages on startup")
    parser.add_argument("--rediscover", action="store_true", help="Re-scan source account for newly arrived messages")
    parser.add_argument("--auth-only", action="store_true", help="Complete interactive OAuth for both accounts and exit")
    parser.add_argument("--non-interactive", action="store_true", help="Fail instead of opening browser if token missing")
    parser.add_argument("--dry-run", action="store_true", help="Simulate label sync and message processing")
    args = parser.parse_args()

    file_handler = logging.FileHandler(args.log_file, encoding="utf-8", errors="replace")
    stream_handler = logging.StreamHandler(sys.stdout)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] [%(threadName)s] %(message)s",
        handlers=[stream_handler, file_handler],
    )

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    src = GmailAccountPool("source", args.credentials, args.source_token, args.timeout, not args.non_interactive)
    dst = GmailAccountPool("dest", args.credentials, args.dest_token, args.timeout, not args.non_interactive)

    limiter = AdaptiveRateLimiter(rate_per_sec=args.rate, burst=max(2.0, float(args.workers)))
    net_guard = NetworkGuard()
    tracker = ActivityTracker()

    src_email = call_with_retry(
        lambda: src.get_service().users().getProfile(userId="me").execute(), limiter, net_guard, src
    )["emailAddress"]
    dst_email = call_with_retry(
        lambda: dst.get_service().users().getProfile(userId="me").execute(), limiter, net_guard, dst
    )["emailAddress"]
    logging.info("Authenticated | Source: %s  --->  Destination: %s", src_email, dst_email)

    if src_email.lower() == dst_email.lower():
        logging.error("Source and destination accounts are identical (%s). Aborting.", src_email)
        sys.exit(1)

    if args.auth_only:
        logging.info("OAuth tokens saved successfully. Ready for background/daemon execution.")
        sys.exit(0)

    db = StateDB(args.db)
    reporter = StatusReporter(db, tracker, src_email, dst_email, args.delete_mode, args.status_file, args.summary_log)

    try:
        if args.retry_failed:
            requeued = db.requeue_failed()
            logging.info("Re-queued %d previously FAILED messages.", requeued)
        if args.rediscover:
            db.set_meta("discovery_complete", None)
            db.set_meta("next_page_token", None)

        start_background_monitors(reporter, tracker, net_guard, args.status_interval, args.stall_timeout)

        label_id_map, label_name_map = sync_labels(src, dst, db, limiter, net_guard, dry_run=args.dry_run)
        discover_messages(src, db, limiter, net_guard, tracker, query=args.query, include_spam_trash=args.include_spam_trash)

        workers = max(1, args.workers)
        max_inflight = workers * 2

        for retry_pass in range(args.auto_retry_passes + 1):
            if STOP_EVENT.is_set():
                break

            if retry_pass > 0:
                requeued = db.requeue_failed(max_attempts=args.auto_retry_passes + 2)
                if requeued == 0:
                    break
                logging.info(
                    "Auto-retry pass %d/%d: re-queued %d FAILED messages after %ds cooldown...",
                    retry_pass,
                    args.auto_retry_passes,
                    requeued,
                    args.retry_cooldown,
                )
                STOP_EVENT.wait(args.retry_cooldown)
                if STOP_EVENT.is_set():
                    break

            in_flight_ids: set[str] = set()
            futures: dict[concurrent.futures.Future, str] = {}

            with concurrent.futures.ThreadPoolExecutor(max_workers=workers, thread_name_prefix="worker") as executor:
                while not STOP_EVENT.is_set():
                    capacity = max_inflight - len(futures)
                    if capacity > 0:
                        rows = db.fetch_work(limit=capacity, exclude_ids=in_flight_ids)
                        for row in rows:
                            mid = row["src_msg_id"]
                            in_flight_ids.add(mid)
                            fut = executor.submit(
                                process_message,
                                row,
                                src,
                                dst,
                                db,
                                label_id_map,
                                label_name_map,
                                limiter,
                                net_guard,
                                tracker,
                                args.delete_mode,
                                args.dry_run,
                            )
                            futures[fut] = mid

                    if not futures:
                        break

                    done, _ = concurrent.futures.wait(
                        futures.keys(), timeout=1.0, return_when=concurrent.futures.FIRST_COMPLETED
                    )
                    for fut in done:
                        mid = futures.pop(fut)
                        in_flight_ids.discard(mid)
                        try:
                            fut.result()
                        except InterruptedError:
                            pass
                        except Exception as exc:
                            clean_err = sanitize_text(exc)
                            tb_text = sanitize_text(traceback.format_exc())
                            logging.error("Message %s failed: %s\n%s", mid, clean_err, tb_text)
                            db.update_message(mid, "FAILED", last_error=clean_err)

        reporter.write(final=True)
        final_stats = db.get_stats()
        if STOP_EVENT.is_set():
            logging.info("Graceful stop complete. Re-run anytime to resume.")
            sys.exit(0)
        if final_stats["remaining_messages"] > 0:
            sys.exit(1)
        logging.info("All discoverable messages processed cleanly.")
    finally:
        db.close()


if __name__ == "__main__":
    main()