import os
import csv
import time
import sqlite3
import logging
import argparse
import subprocess
import getpass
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

# LDAP config (for cost-center command)
LDAP_SERVER = os.getenv("LDAP_SERVER", "ldap://ldap.corp.redhat.com")
LDAP_BASE_DN = os.getenv("LDAP_BASE_DN", "ou=users,dc=redhat,dc=com")
LDAP_BATCH_SIZE = int(os.getenv("LDAP_BATCH_SIZE", "40"))
LDAP_AUTH = os.getenv("LDAP_AUTH", "anonymous")  # "anonymous" or "kerberos"
KERBEROS_USER = os.getenv("KERBEROS_USER")
KERBEROS_CACHE = os.getenv("KERBEROS_CACHE", "/tmp/krb5cc_ldap")
COST_CENTER_CSV = os.getenv("COST_CENTER_CSV")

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

        CREATE TABLE IF NOT EXISTS user_cost_centers (
            account_id TEXT NOT NULL,
            email TEXT,
            cost_center TEXT,
            looked_up_at TEXT NOT NULL,
            PRIMARY KEY(account_id)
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


def init_kerberos():
    """Initialize Kerberos ticket if using kerberos auth.

    Only called when LDAP_AUTH=kerberos. Prompts for password and OTP once,
    then reuses the cached ticket for all subsequent LDAP queries.
    """
    env = os.environ.copy()
    env["KRB5CCNAME"] = f"FILE:{KERBEROS_CACHE}"

    # Check if we already have a valid ticket
    check = subprocess.run(["klist", "-s"], env=env, capture_output=True)
    if check.returncode == 0:
        log.info("Kerberos ticket is valid")
        return

    principal = KERBEROS_USER
    if not principal:
        principal = input("Kerberos username: ")

    password = getpass.getpass(f"Password for {principal}: ")
    otp = input("OTP token: ")

    kinit = subprocess.run(
        ["kinit", principal],
        input=f"{password}{otp}\n",
        env=env,
        capture_output=True,
        text=True,
    )
    if kinit.returncode != 0:
        log.error(f"kinit failed: {kinit.stderr.strip()}")
        raise RuntimeError("Kerberos authentication failed")

    log.info("Kerberos ticket obtained")


def ldap_search_batch(uids):
    """Query LDAP for a batch of UIDs, return dict of uid -> attributes.

    Uses anonymous bind by default. Falls back to Kerberos GSSAPI
    if LDAP_AUTH=kerberos is set in .env.
    """
    if not uids:
        return {}

    # Build OR filter: (|(uid=user1)(uid=user2)...)
    parts = "".join(f"(uid={uid})" for uid in uids)
    ldap_filter = f"(|{parts})"

    attrs = ["uid", "mail", "rhatCostCenterDesc", "employeeType", "rhatDeactivated"]

    if LDAP_AUTH == "kerberos":
        cmd = [
            "ldapsearch", "-N", "-Q", "-Y", "GSSAPI",
            "-H", LDAP_SERVER,
            "-LLL", "-b", LDAP_BASE_DN,
            ldap_filter,
        ] + attrs
        env = os.environ.copy()
        env["KRB5CCNAME"] = f"FILE:{KERBEROS_CACHE}"
    else:
        cmd = [
            "ldapsearch", "-x",
            "-H", LDAP_SERVER,
            "-LLL", "-b", LDAP_BASE_DN,
            ldap_filter,
        ] + attrs
        env = None

    result = subprocess.run(cmd, capture_output=True, text=True, timeout=30, env=env)
    if result.returncode != 0:
        log.error(f"ldapsearch failed: {result.stderr.strip()}")
        return {}

    return parse_ldif(result.stdout)


def parse_ldif(ldif_text):
    """Parse LDIF output into dict of uid -> {attribute: value}."""
    results = {}
    current = {}

    for line in ldif_text.splitlines():
        if not line.strip():
            if "uid" in current:
                results[current["uid"]] = current
            current = {}
            continue

        if ": " in line:
            key, _, value = line.partition(": ")
            current[key] = value

    # Catch last entry
    if "uid" in current:
        results[current["uid"]] = current

    return results


def get_emails_for_accounts(conn, account_ids):
    """Get emails for account IDs from the daily_user_logins + directory API.

    First checks the user_cost_centers cache for known emails,
    then fetches missing ones from the Atlassian directory API.
    Returns dict of account_id -> email.
    """
    emails = {}
    to_fetch = []

    for aid in account_ids:
        row = conn.execute(
            "SELECT email FROM user_cost_centers WHERE account_id = ? AND email IS NOT NULL",
            (aid,),
        ).fetchone()
        if row:
            emails[aid] = row[0]
        else:
            to_fetch.append(aid)

    if to_fetch:
        log.info(f"  Fetching emails for {len(to_fetch)} users from directory API...")
        url = f"{API_BASE}/admin/v2/orgs/{ORG_ID}/directories/{DIRECTORY_ID}/users"
        # Fetch in batches of 100 (API limit)
        for i in range(0, len(to_fetch), 100):
            batch = to_fetch[i:i + 100]
            batch_str = ",".join(batch)
            resp = api_get(url, params={"accountIds": batch_str, "limit": 100})
            data = resp.json()
            for user in data.get("data", []):
                aid = user.get("accountId")
                email = user.get("email")
                if aid and email:
                    emails[aid] = email

    return emails


def resolve_cost_centers(conn, account_ids):
    """Resolve cost centers for a set of account IDs.

    1. Check cache (user_cost_centers table)
    2. For uncached: get emails from Atlassian API, extract UIDs, query LDAP in batches
    3. Cache results for future runs
    """
    results = {}
    uncached_ids = []

    for aid in account_ids:
        row = conn.execute(
            "SELECT cost_center FROM user_cost_centers WHERE account_id = ?",
            (aid,),
        ).fetchone()
        if row:
            results[aid] = row[0]
        else:
            uncached_ids.append(aid)

    if not uncached_ids:
        log.info("  All users found in cache")
        return results

    log.info(f"  {len(uncached_ids)} users not in cache, resolving via LDAP...")

    # Get emails for uncached users
    emails = get_emails_for_accounts(conn, uncached_ids)

    # Extract UIDs from emails (user@redhat.com -> user)
    uid_to_account = {}
    for aid in uncached_ids:
        email = emails.get(aid)
        if email and "@" in email:
            uid = email.split("@")[0]
            uid_to_account[uid] = (aid, email)

    # Query LDAP in batches
    uids = list(uid_to_account.keys())
    ldap_results = {}
    for i in range(0, len(uids), LDAP_BATCH_SIZE):
        batch = uids[i:i + LDAP_BATCH_SIZE]
        log.info(f"  LDAP batch {i // LDAP_BATCH_SIZE + 1}: querying {len(batch)} users...")
        batch_results = ldap_search_batch(batch)
        ldap_results.update(batch_results)
        time.sleep(0.1)

    # Store results
    now = datetime.now(timezone.utc).isoformat()
    for uid, (aid, email) in uid_to_account.items():
        ldap_entry = ldap_results.get(uid, {})
        cost_center = ldap_entry.get("rhatCostCenterDesc", "unknown")
        conn.execute(
            "INSERT OR REPLACE INTO user_cost_centers (account_id, email, cost_center, looked_up_at) VALUES (?, ?, ?, ?)",
            (aid, email, cost_center, now),
        )
        results[aid] = cost_center

    # Handle users with no email
    for aid in uncached_ids:
        if aid not in results:
            conn.execute(
                "INSERT OR REPLACE INTO user_cost_centers (account_id, email, cost_center, looked_up_at) VALUES (?, ?, ?, ?)",
                (aid, None, "unknown", now),
            )
            results[aid] = "unknown"

    conn.commit()
    return results


def load_cost_center_mapping(csv_path):
    """Load cost center sorting/grouping rules from CSV.

    Expected format TBD - will determine sort order and grouping
    of cost centers in the output.
    """
    if not csv_path or not os.path.exists(csv_path):
        return None
    with open(csv_path, newline="") as f:
        reader = csv.DictReader(f)
        return list(reader)


def show_cost_center_report(target_date=None):
    """Show login breakdown by cost center for a given date."""
    conn = init_db()
    if target_date is None:
        target_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    # Get all unique users who logged in on this date
    rows = conn.execute(
        "SELECT DISTINCT account_id FROM daily_user_logins WHERE date = ?",
        (target_date,),
    ).fetchall()

    if not rows:
        print(f"No login data for {target_date}. Run 'counts' first.")
        conn.close()
        return

    account_ids = {r[0] for r in rows}

    # Init Kerberos if needed (only prompts if ticket is expired/missing)
    if LDAP_AUTH == "kerberos":
        try:
            init_kerberos()
        except RuntimeError:
            conn.close()
            return

    display_date = datetime.strptime(target_date, "%Y-%m-%d").strftime("%m/%d")

    cost_centers = resolve_cost_centers(conn, account_ids)

    # Aggregate by cost center
    cc_counts = {}
    for cc in cost_centers.values():
        cc_counts[cc] = cc_counts.get(cc, 0) + 1

    # Sort by CSV mapping if available, otherwise alphabetically
    mapping = load_cost_center_mapping(COST_CENTER_CSV)
    if mapping:
        sort_order = {row.get("cost_center", ""): i for i, row in enumerate(mapping)}
        sorted_ccs = sorted(cc_counts.items(), key=lambda x: sort_order.get(x[0], 999999))
    else:
        sorted_ccs = sorted(cc_counts.items(), key=lambda x: x[0])

    print(f"\n  Cost Center Breakdown for {display_date}")
    print(f"  {'─' * 40}")
    for cc, count in sorted_ccs:
        print(f"    {cc}: {count}")
    print(f"  {'─' * 40}")
    print(f"    Total: {len(account_ids)}")

    conn.close()


def show_history(days=30):
    """Display recorded counts for the last N days."""
    conn = init_db()

    rows = conn.execute(
        """
        SELECT date, group_id, group_name, logged_in_users, new_users
        FROM daily_user_counts
        ORDER BY date ASC, group_name
        LIMIT ?
        """,
        (days * len(GROUPS),),
    ).fetchall()

    if not rows:
        print("No data recorded yet.")
        conn.close()
        return

    # Organize by product (Confluence / Jira)
    confluence_rows = []
    jira_rows = []
    for date, group_id, group_name, logged_in, new in rows:
        if "confluence" in group_name.lower():
            confluence_rows.append((date, logged_in, new))
        elif "jira" in group_name.lower():
            jira_rows.append((date, logged_in, new))

    for label, product_rows in [("Confluence", confluence_rows), ("Jira", jira_rows)]:
        print(f"\n  {label}")
        print(f"  {'─' * 30}")
        for date, logged_in, new in product_rows:
            display_date = datetime.strptime(date, "%Y-%m-%d").strftime("%m/%d")
            print(f"    {display_date}  Logins: {logged_in}  New: {new}")

    # Total deduped logins per product (cumulative unique users up to each date)
    all_dates = sorted({r[0] for r in rows})
    for label, group in [("Confluence", GROUPS[0]), ("Jira", GROUPS[1])]:
        print(f"\n  {label} Total Unique Logins")
        print(f"  {'─' * 30}")
        for target_date in all_dates:
            unique_ids = conn.execute(
                """
                SELECT COUNT(DISTINCT account_id) FROM daily_user_logins
                WHERE group_id = ? AND date <= ?
                """,
                (group["id"], target_date),
            ).fetchone()[0]
            display_date = datetime.strptime(target_date, "%Y-%m-%d").strftime("%m/%d")
            print(f"    {display_date}  Unique Users: {unique_ids}")

    conn.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Track daily user login counts for Atlassian groups"
    )
    parser.add_argument(
        "command",
        nargs="?",
        default="counts",
        choices=["counts", "history", "cost-center"],
        help="counts: record counts (default), history: show stored data, cost-center: breakdown by cost center (in dev)",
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
    elif args.command == "cost-center":
        show_cost_center_report(args.date)
