import os
import time
import sqlite3
import logging
import argparse
import requests
from datetime import datetime, timezone, timedelta, date
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

API_BASE = "https://api.atlassian.com"
ORG_ID = os.getenv("ATLASSIAN_ORG_ID")
DIRECTORY_ID = os.getenv("ATLASSIAN_DIRECTORY_ID")
API_KEY = os.getenv("ATLASSIAN_API_KEY")

GROUPS = [
    {
        "id": os.getenv("CONFLUENCE_GROUP_ID"),
        "name": os.getenv("CONFLUENCE_GROUP_NAME", "confluence-users-uat-3-2-redhat"),
    },
    {
        "id": os.getenv("JIRA_GROUP_ID"),
        "name": os.getenv("JIRA_GROUP_NAME", "jira-users-uat-3-2-redhat"),
    },
]

DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "user_counts.db")


def init_db():
    conn = sqlite3.connect(DB_PATH)
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS daily_user_counts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            date TEXT NOT NULL,
            group_id TEXT NOT NULL,
            group_name TEXT NOT NULL,
            total_members INTEGER NOT NULL,
            logged_in_users INTEGER NOT NULL,
            new_users INTEGER NOT NULL DEFAULT 0,
            recorded_at TEXT NOT NULL,
            UNIQUE(date, group_id)
        );
        """
    )
    conn.commit()
    return conn


def get_headers():
    return {
        "Authorization": f"Bearer {API_KEY}",
        "Accept": "application/json",
    }


def api_get(url, params=None, max_retries=5):
    """GET with retry on 429 rate limiting."""
    for attempt in range(max_retries):
        resp = requests.get(url, headers=get_headers(), params=params)
        if resp.status_code == 429:
            retry_after = int(resp.headers.get("Retry-After", 60))
            log.warning(f"  Rate limited, waiting {retry_after}s (attempt {attempt + 1}/{max_retries})...")
            time.sleep(retry_after)
            continue
        resp.raise_for_status()
        return resp
    resp.raise_for_status()  # raise on final failure


def get_group_members(group_id):
    """Fetch all members of a group via the v2 users endpoint filtered by groupId.

    Returns set of account IDs.
    Endpoint: GET /admin/v2/orgs/{orgId}/directories/{directoryId}/users?groupIds={groupId}
    """
    url = f"{API_BASE}/admin/v2/orgs/{ORG_ID}/directories/{DIRECTORY_ID}/users"
    account_ids = set()
    cursor = None

    while True:
        params = {"groupIds": group_id, "limit": 100}
        if cursor:
            params["cursor"] = cursor

        resp = api_get(url, params=params)
        data = resp.json()

        users = data.get("data", [])
        for user in users:
            account_id = user.get("accountId")
            if account_id:
                account_ids.add(account_id)

        next_link = data.get("links", {}).get("next")
        if next_link and users:
            cursor = next_link
        else:
            break

    return account_ids


def get_login_events_for_date(target_date):
    """Fetch user_login events from the org events API for a specific date.

    Returns set of account IDs that logged in.
    Endpoint: GET /admin/v1/orgs/{orgId}/events?action=user_login
    Uses epoch milliseconds for from/to parameters.
    """
    start = datetime.strptime(target_date, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    end = start + timedelta(days=1)

    url = f"{API_BASE}/admin/v1/orgs/{ORG_ID}/events"
    login_account_ids = set()
    params = {
        "action": "user_login",
        "from": int(start.timestamp() * 1000),
        "to": int(end.timestamp() * 1000),
    }

    page = 0
    while True:
        resp = api_get(url, params=params)
        data = resp.json()
        page += 1

        events = data.get("data", [])
        log.debug(f"  Events page {page}: {len(events)} events, status={resp.status_code}, url={resp.url[:120]}")
        if page == 1 and not events:
            log.debug(f"  Response body: {resp.text[:500]}")

        for event in events:
            actor = event.get("attributes", {}).get("actor", {})
            account_id = actor.get("id")
            if account_id:
                login_account_ids.add(account_id)

        next_url = data.get("links", {}).get("next")
        if next_url and events:
            if "cursor=" in next_url:
                params["cursor"] = next_url.split("cursor=")[1].split("&")[0]
            else:
                break
        else:
            break

    return login_account_ids


def get_previously_seen_users(conn, group_id, before_date):
    """Get all account IDs that have logged in for a group before a given date."""
    rows = conn.execute(
        """
        SELECT DISTINCT account_id FROM daily_user_logins
        WHERE group_id = ? AND date < ?
        """,
        (group_id, before_date),
    ).fetchall()
    return {r[0] for r in rows}


def record_counts(target_date=None):
    """Fetch group members, cross-reference with login events, and store counts.

    For each group, records:
    - total_members: all users in the group (includes invited)
    - logged_in_users: members who have a user_login event for the target date
    - new_users: members who logged in on target date but not on any prior recorded day
    """
    conn = init_db()
    # Also create a detail table to track which users logged in each day per group
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS daily_user_logins (
            date TEXT NOT NULL,
            group_id TEXT NOT NULL,
            account_id TEXT NOT NULL,
            UNIQUE(date, group_id, account_id)
        )
        """
    )
    conn.commit()

    if target_date is None:
        target_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    now = datetime.now(timezone.utc).isoformat()

    log.info(f"Fetching login events for {target_date}...")
    try:
        logins = get_login_events_for_date(target_date)
    except requests.exceptions.HTTPError as e:
        log.error(f"Events API error: {e}")
        if e.response is not None:
            log.error(f"Response: {e.response.text}")
        conn.close()
        return

    log.info(f"  {len(logins)} unique users logged in org-wide on {target_date}")

    for group in GROUPS:
        try:
            log.info(f"Fetching members for {group['name']}...")
            members = get_group_members(group["id"])
            total = len(members)
            group_logins = members & logins
            logged_in = len(group_logins)

            # Store individual login records for new-user tracking
            for account_id in group_logins:
                conn.execute(
                    "INSERT OR IGNORE INTO daily_user_logins (date, group_id, account_id) VALUES (?, ?, ?)",
                    (target_date, group["id"], account_id),
                )

            # Calculate new users (logged in today, never seen before in this group)
            previously_seen = get_previously_seen_users(conn, group["id"], target_date)
            new_users = len(group_logins - previously_seen)

            conn.execute(
                """
                INSERT INTO daily_user_counts (date, group_id, group_name, total_members, logged_in_users, new_users, recorded_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(date, group_id) DO UPDATE SET
                    total_members = excluded.total_members,
                    logged_in_users = excluded.logged_in_users,
                    new_users = excluded.new_users,
                    recorded_at = excluded.recorded_at
                """,
                (target_date, group["id"], group["name"], total, logged_in, new_users, now),
            )
            log.info(f"  {target_date} | {group['name']}: {logged_in} logged in, {new_users} new / {total} total members")
        except requests.exceptions.HTTPError as e:
            log.error(f"Error fetching {group['name']}: {e}")
            if e.response is not None:
                log.error(f"Response: {e.response.text}")

    conn.commit()
    conn.close()


def record_date_range(start_date, end_date):
    """Record counts for each day in a date range (inclusive)."""
    start = datetime.strptime(start_date, "%Y-%m-%d").date()
    end = datetime.strptime(end_date, "%Y-%m-%d").date()
    current = start
    while current <= end:
        date_str = current.strftime("%Y-%m-%d")
        log.info(f"\n{'='*60}")
        log.info(f"Processing {date_str}...")
        log.info(f"{'='*60}")
        record_counts(date_str)
        current += timedelta(days=1)


def show_history(days=30):
    """Display recorded counts for the last N days."""
    conn = init_db()

    print(f"\n{'='*80}")
    print("DAILY USER COUNTS (Logged In / New / Total Members)")
    print(f"{'='*80}")
    rows = conn.execute(
        """
        SELECT date, group_name, total_members, logged_in_users, new_users
        FROM daily_user_counts
        ORDER BY date ASC, group_name
        LIMIT ?
        """,
        (days * len(GROUPS),),
    ).fetchall()

    if rows:
        print(f"{'Date':<12} {'Group':<40} {'Total':>6} {'Logins':>7} {'New':>5}")
        print("-" * 72)
        for date, group_name, total, logged_in, new in rows:
            print(f"{date:<12} {group_name:<40} {total:>6} {logged_in:>7} {new:>5}")
    else:
        print("No data recorded yet.")

    conn.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Track daily user login counts for Atlassian groups"
    )
    parser.add_argument(
        "command",
        nargs="?",
        default="counts",
        choices=["counts", "history"],
        help="counts: record counts (default), history: show stored data",
    )
    parser.add_argument(
        "--days",
        type=int,
        default=30,
        help="Number of days to show in history (default: 30)",
    )
    parser.add_argument(
        "--date",
        type=str,
        default=None,
        help="Target date (YYYY-MM-DD, default: today UTC)",
    )
    parser.add_argument(
        "--from",
        dest="from_date",
        type=str,
        default=None,
        help="Start date for range (YYYY-MM-DD)",
    )
    parser.add_argument(
        "--to",
        dest="to_date",
        type=str,
        default=None,
        help="End date for range (YYYY-MM-DD, inclusive)",
    )
    args = parser.parse_args()

    missing = []
    if not ORG_ID:
        missing.append("ATLASSIAN_ORG_ID")
    if not DIRECTORY_ID:
        missing.append("ATLASSIAN_DIRECTORY_ID")
    if not API_KEY:
        missing.append("ATLASSIAN_API_KEY")

    if missing and args.command != "history":
        print(f"Missing required env vars: {', '.join(missing)}")
        print("Copy .env.example to .env and fill in the values.")
        exit(1)

    if args.command == "history":
        show_history(args.days)
    elif args.command == "counts":
        if args.from_date and args.to_date:
            record_date_range(args.from_date, args.to_date)
        else:
            record_counts(args.date)
