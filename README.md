# Gmail-to-Gmail Migrator

A multithreaded, crash-safe, auto-resuming Python utility for migrating entire Gmail mailboxes from one account to another via the Gmail API. It preserves user labels (including nested hierarchies and colors), verifies destination delivery before touching source emails, tracks cumulative data volume, and checkpoints every state transition in SQLite (`WAL` mode).

## Features

- **Crash-Safe State Machine:** Tracks every message through `PENDING → UPLOADING → UPLOADED → VERIFIED → DELETED` in SQLite (`WAL` mode) so interrupted runs resume cleanly without duplicating messages.
- **Label & Hierarchy Preservation:** Syncs custom labels (parent-first for nested labels, visibility settings, and colors) and maps system labels (`INBOX`, `SENT`, `STARRED`, `UNREAD`, `IMPORTANT`, categories, etc.).
- **Safe Source Cleanup:** Moves source messages to Trash (`--delete-mode trash`, default), permanently deletes (`permanent`), or leaves them untouched (`none`) only *after* confirming the message and its labels exist in the destination account.
- **Binary-Safe Resumable Uploads:** Forces `uploadType=resumable` (`resumable=True`) with `mimetype="message/rfc822"` to preserve raw 8-bit/non-ASCII MIME payloads bit-for-bit and avoid Python `email.generator` ASCII encoding crashes.
- **Edge-Case Resilience:**
  - Synthesizes missing `Date:` headers from `Received:` timestamps so `internalDateSource=dateHeader` preserves original dates.
  - Handles Gmail `Message-ID` normalization gracefully (logs a warning while still verifying destination ID and labels).
  - Sanitizes surrogate-escaped and non-ASCII strings across logs, status dashboards, and `rfc822msgid:` deduplication queries.
- **Rate Limiting, Network Guard & Watchdog:** Includes a thread-safe token-bucket limiter with global `429` cooldowns, automatic pause/resume during ISP or Wi-Fi drops, proactive OAuth token refresh, and a configurable stall watchdog.
- **Live Monitoring:** Writes an atomic live dashboard (`migration_status.txt`) and an append-only audit trail (`migration_summary.log`).

## Prerequisites

- **Python 3.10+** recommended (compatible with Python 3.9+, though `google-auth` emits deprecation warnings on 3.9).
- A **Google Cloud Project** with the **Gmail API** enabled and an **OAuth 2.0 Desktop App** client JSON (`credentials.json`):
  1. Open [Google Cloud Console](https://console.cloud.google.com/) and create or select a project.
  2. Enable the **Gmail API** (*APIs & Services → Library*).
  3. Configure the **OAuth consent screen** (*External → Testing*) and add **both** the source and destination Gmail addresses under **Test users**.
  4. Under *Credentials → Create Credentials → OAuth client ID*, choose **Desktop app**, download the JSON file, and save it as `credentials.json` in the project directory.

## Installation

```bash
git clone <your-repo-url>
cd gmail-migrator
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Quick Start

### 1. Authenticate Both Accounts (Interactive)

Run `--auth-only` once to open browser OAuth flows for the source account first, then the destination account. Tokens are saved locally with `0600` permissions (`token_source.json`, `token_dest.json`).

```bash
.venv/bin/python3 gmail_migrator.py --auth-only
```

### 2. Run a Dry Run (Recommended)

Verify label mapping and message discovery without uploading or modifying anything:

```bash
.venv/bin/python3 gmail_migrator.py --dry-run --query "newer_than:7d"
```

### 3. Run the Migration

Recommended settings for large mailboxes (50,000+ messages) to stay comfortably within Gmail's per-user write quota:

```bash
.venv/bin/python3 gmail_migrator.py \
  --non-interactive \
  --delete-mode trash \
  --workers 2 \
  --rate 1.1 \
  --stall-timeout 900
```

### 4. Run Unattended in the Background (macOS)

Use `nohup` with `caffeinate -i` so macOS stays awake while migrating overnight:

```bash
nohup caffeinate -i .venv/bin/python3 gmail_migrator.py \
  --non-interactive --delete-mode trash --workers 2 --rate 1.1 --stall-timeout 900 \
  > stdout.log 2> stderr.log &
```

Monitor progress anytime:

```bash
cat migration_status.txt
tail -f migration_summary.log
```

## CLI Options

| Flag | Default | Description |
| :--- | :--- | :--- |
| `--credentials` | `credentials.json` | Path to Google OAuth Desktop client JSON |
| `--source-token` | `token_source.json` | OAuth token file for the source Gmail account |
| `--dest-token` | `token_dest.json` | OAuth token file for the destination Gmail account |
| `--db` | `migration_state.db` | SQLite checkpoint database path |
| `--status-file` | `migration_status.txt` | Atomic live status dashboard output |
| `--summary-log` | `migration_summary.log` | Append-only summary audit log |
| `--log-file` | `migration.log` | Detailed execution & error log |
| `--query` | `""` | Optional Gmail search filter (e.g., `label:Work`, `before:2024/01/01`) |
| `--include-spam-trash` | `False` | Include Spam and Trash during discovery |
| `--delete-mode` | `trash` | Source action after verification: `trash`, `permanent`, or `none` |
| `--workers` | `4` | Concurrent worker threads (`2` recommended for sustained multi-hour runs) |
| `--rate` | `4.0` | Target emails/sec across all workers (`1.0`–`1.5` avoids 429 throttling) |
| `--timeout` | `60` | Per-request HTTP socket timeout in seconds |
| `--status-interval` | `30` | Seconds between status dashboard updates |
| `--stall-timeout` | `300` | Watchdog exit timeout (code `2`) if no progress occurs (`600`–`900` recommended for large attachments) |
| `--auto-retry-passes` | `3` | Automatic retry passes for `FAILED` messages at end of run |
| `--retry-cooldown` | `30` | Cooldown seconds before each auto-retry pass |
| `--retry-failed` | `False` | Re-queue all previously `FAILED` messages on startup |
| `--rediscover` | `False` | Re-scan source mailbox to catch newly arrived emails |
| `--auth-only` | `False` | Complete interactive OAuth for both accounts and exit |
| `--non-interactive` | `False` | Fail instead of opening a browser if a token is missing |
| `--dry-run` | `False` | Simulate label sync and message processing without writing |

## Post-Migration Workflows

- **Retry any failed messages:**
  ```bash
  .venv/bin/python3 gmail_migrator.py --non-interactive --delete-mode trash --workers 2 --rate 1.1 --retry-failed
  ```
- **Catch up newly arrived emails after a long run:**
  ```bash
  .venv/bin/python3 gmail_migrator.py --non-interactive --delete-mode trash --workers 2 --rate 1.1 --rediscover
  ```
- **Inspect queue state directly in SQLite:**
  ```bash
  sqlite3 migration_state.db "SELECT status, COUNT(*) FROM messages GROUP BY status;"
  ```

## Security & Cleanup Notes

- Never commit `credentials.json`, `token_*.json`, `migration_state.db`, or `*.log` files (all excluded via `.gitignore`).
- When using `--delete-mode trash`, migrated originals remain in the source account's **Trash** for 30 days as a rollback buffer before Gmail purges them automatically.
- After migration is complete, revoke the OAuth app access from your Google Account (*Security → Third-party apps & services*) and delete local `token_*.json` files.