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
            cost_center_country TEXT,
            cost_center_name TEXT,
            cost_center_number TEXT,
            looked_up_at TEXT NOT NULL,
            PRIMARY KEY(account_id)
        );
        """
    )
    # Migrate: add new cost center columns if missing (for existing DBs)
    cursor = conn.execute("PRAGMA table_info(user_cost_centers)")
    existing_cols = {row[1] for row in cursor.fetchall()}
    for col in ["cost_center_country", "cost_center_name", "cost_center_number"]:
        if col not in existing_cols:
            conn.execute(f"ALTER TABLE user_cost_centers ADD COLUMN {col} TEXT")

    conn.commit()
    return conn


def get_headers():
    return {
        "Authorization": f"Bearer {API_KEY}",
        "Accept": "application/json",
    }


def api_get(url, params=None, max_retries=5):
    """GET with retry on 429 rate limiting and connection errors."""
    for attempt in range(max_retries):
        try:
            resp = requests.get(url, headers=get_headers(), params=params)
        except (requests.exceptions.ConnectionError, requests.exceptions.Timeout) as e:
            wait = min(30 * (attempt + 1), 120)
            log.warning(f"  Connection error, waiting {wait}s (attempt {attempt + 1}/{max_retries}): {e}")
            time.sleep(wait)
            continue
        if resp.status_code == 429:
            retry_after = int(resp.headers.get("Retry-After", 60))
            log.warning(f"  Rate limited, waiting {retry_after}s (attempt {attempt + 1}/{max_retries})...")
            time.sleep(retry_after)
            continue
        resp.raise_for_status()
        return resp
    raise requests.exceptions.ConnectionError(f"Failed after {max_retries} retries")


def get_group_members(group_id):
    """Fetch all members of a group via the v2 users endpoint filtered by groupId.

    Returns (set of account IDs, dict of account_id -> email).
    Endpoint: GET /admin/v2/orgs/{orgId}/directories/{directoryId}/users?groupIds={groupId}
    """
    url = f"{API_BASE}/admin/v2/orgs/{ORG_ID}/directories/{DIRECTORY_ID}/users"
    account_ids = set()
    emails = {}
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
                email = user.get("email")
                if email:
                    emails[account_id] = email

        next_link = data.get("links", {}).get("next")
        if next_link and users:
            cursor = next_link
        else:
            break

    return account_ids, emails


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

    all_member_emails = {}
    for group in GROUPS:
        try:
            log.info(f"Fetching members for {group['name']}...")
            members, member_emails = get_group_members(group["id"])
            all_member_emails.update(member_emails)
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

    # Auto-resolve cost centers for any new users not yet cached
    all_logged_in = conn.execute(
        "SELECT DISTINCT account_id FROM daily_user_logins WHERE date = ?",
        (target_date,),
    ).fetchall()
    new_ids = set()
    for (aid,) in all_logged_in:
        row = conn.execute(
            "SELECT 1 FROM user_cost_centers WHERE account_id = ?", (aid,)
        ).fetchone()
        if not row:
            new_ids.add(aid)

    if new_ids:
        log.info(f"Resolving cost centers for {len(new_ids)} new users...")
        try:
            if LDAP_AUTH == "kerberos":
                init_kerberos()
            resolve_cost_centers(conn, new_ids, prefetched_emails=all_member_emails)
            conn.commit()
        except Exception as e:
            log.warning(f"LDAP lookup skipped (not connected?): {e}")
    else:
        log.info("All users already have cost centers cached")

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

    try:
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=30, env=env)
    except (subprocess.TimeoutExpired, FileNotFoundError, OSError) as e:
        log.warning(f"LDAP unavailable: {e}")
        return {}
    if result.returncode != 0:
        log.warning(f"ldapsearch failed: {result.stderr.strip()}")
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
    """Get emails for account IDs from cache or directory API.

    First checks the user_cost_centers cache for known emails,
    then paginates through the full directory to find the rest.
    Returns dict of account_id -> email.
    """
    emails = {}
    to_fetch = set()

    for aid in account_ids:
        row = conn.execute(
            "SELECT email FROM user_cost_centers WHERE account_id = ? AND email IS NOT NULL",
            (aid,),
        ).fetchone()
        if row:
            emails[aid] = row[0]
        else:
            to_fetch.add(aid)

    if to_fetch:
        log.info(f"  Fetching emails for {len(to_fetch)} users from directory API...")
        url = f"{API_BASE}/admin/v2/orgs/{ORG_ID}/directories/{DIRECTORY_ID}/users"
        to_fetch_list = list(to_fetch)
        found = 0
        batch_size = 5
        for i in range(0, len(to_fetch_list), batch_size):
            batch = to_fetch_list[i:i + batch_size]
            batch_str = ",".join(batch)
            resp = api_get(url, params={"accountIds": batch_str, "limit": batch_size})
            data = resp.json()
            for user in data.get("data", []):
                aid = user.get("accountId")
                email = user.get("email")
                if aid and email:
                    emails[aid] = email
                    found += 1
            if (i // batch_size + 1) % 100 == 0:
                log.info(f"    ...fetched {i + batch_size}/{len(to_fetch_list)} emails")

        log.info(f"  Found emails for {found}/{len(to_fetch)} users")

    return emails


def parse_cost_center(raw):
    """Parse a cost center string like 'US.R&D Portfolio Lifecycle Management.655'.

    Returns dict with keys: full, country, name, number.
    Format: {country}.{name}.{number}
    The last dot-segment is the numeric code, the first is the country,
    and everything in between is the descriptive name.
    """
    if not raw or raw == "unknown":
        return {"full": raw or "unknown", "country": None, "name": None, "number": None}

    parts = raw.split(".")
    if len(parts) >= 3:
        country = parts[0]
        number = parts[-1]
        name = ".".join(parts[1:-1])
        return {"full": raw, "country": country, "name": name, "number": number}
    elif len(parts) == 2:
        return {"full": raw, "country": parts[0], "name": parts[1], "number": None}
    else:
        return {"full": raw, "country": None, "name": raw, "number": None}


def format_cost_center(parsed):
    """Format parsed cost center for display.

    Example: 'US.R&D Portfolio Lifecycle Management #655'
    """
    if not parsed.get("country"):
        return parsed.get("full", "unknown")
    parts = [parsed["country"]]
    if parsed.get("name"):
        parts.append(parsed["name"])
    label = ".".join(parts)
    if parsed.get("number"):
        label += f" #{parsed['number']}"
    return label


def resolve_cost_centers(conn, account_ids, prefetched_emails=None):
    """Resolve cost centers for a set of account IDs.

    1. Check cache (user_cost_centers table)
    2. For uncached: get emails (from prefetched or Atlassian API), extract UIDs, query LDAP
    3. Cache results for future runs

    If prefetched_emails is provided (dict of account_id -> email), uses those
    instead of calling the directory API, which avoids slow pagination.
    """
    results = {}
    uncached_ids = []

    for aid in account_ids:
        row = conn.execute(
            "SELECT cost_center, cost_center_country, cost_center_name, cost_center_number FROM user_cost_centers WHERE account_id = ?",
            (aid,),
        ).fetchone()
        if row and row[0] and row[0] != "unknown":
            results[aid] = {"full": row[0], "country": row[1], "name": row[2], "number": row[3]}
        else:
            uncached_ids.append(aid)

    if not uncached_ids:
        log.info("  All users found in cache")
        return results

    log.info(f"  {len(uncached_ids)} users not in cache, resolving via LDAP...")

    # Get emails for uncached users
    if prefetched_emails:
        emails = {aid: prefetched_emails[aid] for aid in uncached_ids if aid in prefetched_emails}
        missing = len(uncached_ids) - len(emails)
        if missing > 0:
            log.info(f"  {missing} users missing from prefetched emails, fetching from API...")
            api_emails = get_emails_for_accounts(conn, [aid for aid in uncached_ids if aid not in prefetched_emails])
            emails.update(api_emails)
    else:
        emails = get_emails_for_accounts(conn, uncached_ids)

    # Extract UIDs from emails (user@redhat.com -> user)
    uid_to_account = {}
    for aid in uncached_ids:
        email = emails.get(aid)
        if email and "@" in email:
            uid = email.split("@")[0]
            uid_to_account[uid] = (aid, email)

    # Query LDAP in batches (fail fast if LDAP is unreachable)
    uids = list(uid_to_account.keys())
    ldap_results = {}
    ldap_failed = False
    for i in range(0, len(uids), LDAP_BATCH_SIZE):
        batch = uids[i:i + LDAP_BATCH_SIZE]
        log.info(f"  LDAP batch {i // LDAP_BATCH_SIZE + 1}: querying {len(batch)} users...")
        batch_results = ldap_search_batch(batch)
        if not batch_results and i == 0:
            log.warning("  LDAP unreachable, skipping cost center resolution")
            ldap_failed = True
            break
        ldap_results.update(batch_results)
        time.sleep(0.1)

    if ldap_failed:
        return results

    # Store results
    now = datetime.now(timezone.utc).isoformat()
    for uid, (aid, email) in uid_to_account.items():
        ldap_entry = ldap_results.get(uid, {})
        raw_cc = ldap_entry.get("rhatCostCenterDesc", "unknown")
        parsed = parse_cost_center(raw_cc)
        conn.execute(
            """INSERT OR REPLACE INTO user_cost_centers
               (account_id, email, cost_center, cost_center_country, cost_center_name, cost_center_number, looked_up_at)
               VALUES (?, ?, ?, ?, ?, ?, ?)""",
            (aid, email, parsed["full"], parsed["country"], parsed["name"], parsed["number"], now),
        )
        results[aid] = parsed

    # Handle users with no email
    for aid in uncached_ids:
        if aid not in results:
            parsed = parse_cost_center("unknown")
            conn.execute(
                """INSERT OR REPLACE INTO user_cost_centers
                   (account_id, email, cost_center, cost_center_country, cost_center_name, cost_center_number, looked_up_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?)""",
                (aid, None, "unknown", None, None, None, now),
            )
            results[aid] = parsed

    conn.commit()
    return results


def load_cost_center_mapping(csv_path):
    """Load cost center org membership from CSV.

    CSV columns: Name, Job Title, Email, Cost Center Code, Location, Manager UID
    Returns dict of email (lowercase) -> cost center code, or None if no CSV.
    """
    if not csv_path or not os.path.exists(csv_path):
        return None
    mapping = {}
    with open(csv_path, newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            email = (row.get("Email") or "").strip().lower()
            cc_code = (row.get("Cost Center Code") or "").strip()
            if email and cc_code:
                mapping[email] = cc_code
    return mapping


def sync_all_cost_centers():
    """Resolve and cache cost centers for ALL members of all tracked groups.

    This ensures every current group member has a cost center entry in the DB,
    regardless of whether they've logged in.
    """
    conn = init_db()

    if LDAP_AUTH == "kerberos":
        try:
            init_kerberos()
        except RuntimeError:
            conn.close()
            return

    all_account_ids = set()
    all_emails = {}  # account_id -> email
    for group in GROUPS:
        log.info(f"Fetching all members of {group['name']}...")
        members, member_emails = get_group_members(group["id"])
        log.info(f"  {len(members)} members")
        all_account_ids |= members
        all_emails.update(member_emails)

    log.info(f"Total unique members across all groups: {len(all_account_ids)}")
    log.info(f"  Emails collected from group fetch: {len(all_emails)}")

    # Check how many are already cached with real cost centers
    cached = conn.execute(
        "SELECT COUNT(*) FROM user_cost_centers WHERE cost_center IS NOT NULL AND cost_center != 'unknown'"
    ).fetchone()[0]
    log.info(f"  Already cached (with cost center): {cached}")

    # Store emails we already have, then resolve via LDAP
    # Pass pre-fetched emails so resolve doesn't need directory API
    try:
        cost_centers = resolve_cost_centers(conn, all_account_ids, prefetched_emails=all_emails)
    except Exception as e:
        log.warning(f"LDAP lookup failed (not connected?): {e}")
        conn.close()
        return

    # Summary
    cc_counts = {}
    for parsed in cost_centers.values():
        label = format_cost_center(parsed)
        cc_counts[label] = cc_counts.get(label, 0) + 1

    sorted_ccs = sorted(cc_counts.items(), key=lambda x: (-x[1], x[0]))

    print(f"\n  All Members - Cost Center Summary")
    print(f"  {'─' * 50}")
    for cc, count in sorted_ccs:
        print(f"    {cc}: {count}")
    print(f"  {'─' * 50}")
    print(f"    Total: {len(all_account_ids)}")

    conn.close()


def show_cost_center_report(days=30):
    """Show login breakdown by cost center for all recorded dates, split by Confluence/Jira.

    If COST_CENTER_CSV is set, only counts users who appear in that CSV (TCramer's org)
    and groups by their cost center code from the CSV.
    """
    conn = init_db()

    # Get all recorded dates
    all_dates = [r[0] for r in conn.execute(
        "SELECT DISTINCT date FROM daily_user_logins ORDER BY date ASC LIMIT ?",
        (days,),
    ).fetchall()]

    if not all_dates:
        print("No login data recorded yet. Run 'counts' first.")
        conn.close()
        return

    # Load CSV mapping (email -> cost center code) if available
    mapping = load_cost_center_mapping(COST_CENTER_CSV)

    # Build email -> account_id lookup from cached data
    email_to_aid = {}
    aid_to_email = {}
    rows = conn.execute("SELECT account_id, email FROM user_cost_centers WHERE email IS NOT NULL").fetchall()
    for aid, email in rows:
        email_to_aid[email.lower()] = aid
        aid_to_email[aid] = email.lower()

    if mapping:
        # Filter to only accounts in TCramer's org
        org_account_ids = set()
        for email in mapping:
            aid = email_to_aid.get(email)
            if aid:
                org_account_ids.add(aid)
        log.info(f"CSV loaded: {len(mapping)} people in org, {len(org_account_ids)} matched to Atlassian accounts")

    for label, group in [("Confluence", GROUPS[0]), ("Jira", GROUPS[1])]:
        print(f"\n  {label}")
        print(f"  {'─' * 60}")

        for target_date in all_dates:
            display_date = datetime.strptime(target_date, "%Y-%m-%d").strftime("%m/%d")
            rows = conn.execute(
                "SELECT DISTINCT account_id FROM daily_user_logins WHERE date = ? AND group_id = ?",
                (target_date, group["id"]),
            ).fetchall()

            if not rows:
                print(f"    {display_date}  No logins")
                continue

            account_ids = {r[0] for r in rows}

            # Filter to org members if CSV provided
            if mapping:
                account_ids = account_ids & org_account_ids

            # Aggregate by cost center code from CSV (or LDAP cost center if no CSV)
            cc_counts = {}
            for aid in account_ids:
                if mapping:
                    email = aid_to_email.get(aid, "")
                    cc_code = mapping.get(email, "unknown")
                else:
                    row = conn.execute(
                        "SELECT cost_center_number, cost_center FROM user_cost_centers WHERE account_id = ?",
                        (aid,),
                    ).fetchone()
                    cc_code = (row[0] or row[1] or "unknown") if row else "unknown"
                cc_counts[cc_code] = cc_counts.get(cc_code, 0) + 1

            sorted_ccs = sorted(cc_counts.items(), key=lambda x: (-x[1], x[0]))

            print(f"    {display_date}  Logins: {len(account_ids)}")
            for cc, count in sorted_ccs:
                print(f"      {cc}: {count}")

        # Cumulative unique total for this product
        if mapping:
            all_unique = conn.execute(
                "SELECT COUNT(DISTINCT account_id) FROM daily_user_logins WHERE group_id = ?",
                (group["id"],),
            ).fetchone()[0]
            # Filter to org
            all_aids = {r[0] for r in conn.execute(
                "SELECT DISTINCT account_id FROM daily_user_logins WHERE group_id = ?",
                (group["id"],),
            ).fetchall()}
            all_unique = len(all_aids & org_account_ids)
        else:
            all_unique = conn.execute(
                "SELECT COUNT(DISTINCT account_id) FROM daily_user_logins WHERE group_id = ?",
                (group["id"],),
            ).fetchone()[0]
        print(f"  {'─' * 60}")
        print(f"    Total Unique: {all_unique}")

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
        choices=["counts", "history", "cost-center", "sync"],
        help="counts: record counts (default), history: show stored data, cost-center: breakdown by cost center, sync: resolve cost centers for all group members",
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
        show_cost_center_report(args.days)
    elif args.command == "sync":
        sync_all_cost_centers()
