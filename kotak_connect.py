"""
Kotak Neo API - Connection Script
Python 3.13 | Uses raw REST API as documented

3-Step Login Flow:
  1. Register TOTP (one-time via NEO dashboard - not coded here)
  2. Login with TOTP → returns view token + sid
  3. Validate MPIN  → returns trade token

IMPORTANT: API_BASE is HARDCODED to mis.kotaksecurities.com.
  The login API returns a "baseUrl" field like "e21.kotaksecurities.com"
  which is an INTERNAL Kotak server and does NOT resolve on public internet.
  ALL API calls must use API_BASE, never the dynamically returned baseUrl.

Credentials loaded from .env file (never hardcoded).
TOTP is auto-generated using pyotp — TOTP_SECRET MUST be set in .env.
"""

import os
import requests
import pyotp
from dotenv import load_dotenv

# Load credentials from .env file in the same directory as this script
_env_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env")
load_dotenv(_env_path)

# ─── HARDCODED BASE URL ────────────────────────────────────────────────────────
# NEVER use the base_url returned by the API — it resolves to an internal server.
# Verified working: https://mis.kotaksecurities.com
API_BASE = "https://mis.kotaksecurities.com"

# ─── CONFIGURATION (loaded from .env) ────────────────────────────────────────
ACCESS_TOKEN  = os.getenv("ACCESS_TOKEN", "")
MOBILE_NUMBER = os.getenv("MOBILE_NUMBER", "")
UCC           = os.getenv("UCC", "")
MPIN          = os.getenv("MPIN", "")
TOTP_SECRET   = os.getenv("TOTP_SECRET", "")   # Base32 secret from NEO dashboard (REQUIRED)

# ─── API ENDPOINTS (always relative to API_BASE) ──────────────────────────────
LOGIN_URL    = f"{API_BASE}/login/1.0/tradeApiLogin"
VALIDATE_URL = f"{API_BASE}/login/1.0/tradeApiValidate"

# ─── COMMON HEADERS ─────────────────────────────────────────────────────────────

COMMON_HEADERS = {
    "Authorization": ACCESS_TOKEN,
    "neo-fin-key": "neotradeapi",
    "Content-Type": "application/json",
}


def step2_login_with_totp(mobile_number: str, ucc: str, totp: str) -> dict:
    """
    Step 2: Login with TOTP
    Authenticates using mobile number, UCC, and TOTP.
    Returns view token and session identifiers on success.
    """
    headers = {**COMMON_HEADERS}

    payload = {
        "mobileNumber": mobile_number,
        "ucc": ucc,
        "totp": totp,
    }

    print("[Step 2] Logging in with TOTP...")
    response = requests.post(LOGIN_URL, headers=headers, json=payload)

    if response.status_code != 200:
        print(f"  ✗ HTTP Error: {response.status_code}")
        print(f"  Response: {response.text}")
        raise Exception(f"Login failed with HTTP {response.status_code}")

    data = response.json()

    if data.get("data", {}).get("status") != "success":
        print(f"  ✗ Login failed: {data}")
        raise Exception(f"Login failed: {data.get('message', 'Unknown error')}")

    view_token = data["data"]["token"]
    view_sid = data["data"]["sid"]
    greeting = data["data"].get("greetingName", "")
    # hsServerId is returned in the login (step2) response — capture it here
    # It must be a short server name like 'server4' / 'hsneowebsocket4', NOT a UUID
    hs_server_id = data["data"].get("hsServerId", "") or ""

    print(f"  ✓ Login successful! Welcome, {greeting}")
    print(f"  ✓ View Token received (kType: {data['data'].get('kType')})")
    print(f"  ✓ Session ID: {view_sid[:8]}...")
    print(f"  [DEBUG] Login response keys: {list(data.get('data', {}).keys())}")
    print(f"  [DEBUG] hsServerId from login: '{hs_server_id}'")

    return {
        "view_token": view_token,
        "view_sid": view_sid,
        "hs_server_id": hs_server_id,
        "full_response": data["data"],
    }


def step3_validate_mpin(view_token: str, view_sid: str, mpin: str) -> dict:
    """
    Step 3: Validate MPIN (Trading Token Generation)
    Completes authentication by providing the 6-digit MPIN.
    Returns trading token, session data, and base URL for subsequent API calls.
    """
    headers = {
        **COMMON_HEADERS,
        "sid": view_sid,
        "Auth": view_token,
    }

    payload = {
        "mpin": mpin,
    }

    print("[Step 3] Validating MPIN...")
    response = requests.post(VALIDATE_URL, headers=headers, json=payload)

    if response.status_code != 200:
        print(f"  ✗ HTTP Error: {response.status_code}")
        print(f"  Response: {response.text}")
        raise Exception(f"MPIN validation failed with HTTP {response.status_code}")

    data = response.json()

    if data.get("data", {}).get("status") != "success":
        print(f"  ✗ MPIN validation failed: {data}")
        raise Exception(f"MPIN validation failed: {data.get('message', 'Unknown error')}")

    trade_token = data["data"]["token"]
    trade_sid = data["data"]["sid"]
    base_url = data["data"].get("baseUrl", "")
    # hsServerId must be a short server name — do NOT fall back to rid (which is a UUID)
    server_id = data["data"].get("hsServerId", "") or ""

    print(f"  ✓ MPIN validated successfully!")
    print(f"  ✓ Trade Token received (kType: {data['data'].get('kType')})")
    print(f"  ✓ Base URL: {base_url}")
    print(f"  [DEBUG] Validate response keys: {list(data.get('data', {}).keys())}")
    print(f"  [DEBUG] hsServerId from validate: '{server_id}'")
    print(f"  [DEBUG] Session ID: {trade_sid[:8]}...")

    return {
        "trade_token": trade_token,
        "trade_sid": trade_sid,
        # NOTE: We intentionally ignore base_url from API response — it returns
        # internal hostnames like e21.kotaksecurities.com that don't resolve.
        # API_BASE is always used instead.
        "base_url": API_BASE,
        "server_id": server_id,
        "full_response": data["data"],
    }


def connect() -> dict:
    """
    Full connection flow: TOTP login → MPIN validation.
    Returns session info needed for all subsequent API calls.

    IMPORTANT: base_url in returned session is ALWAYS API_BASE (mis.kotaksecurities.com).
    The API-returned baseUrl resolves to internal servers and causes DNS failures.

    TOTP_SECRET must be set in .env for unattended bot operation.
    """
    # Validate core credentials
    missing = [k for k, v in [
        ("ACCESS_TOKEN", ACCESS_TOKEN), ("MOBILE_NUMBER", MOBILE_NUMBER),
        ("UCC", UCC), ("MPIN", MPIN),
    ] if not v]
    if missing:
        raise ValueError(
            f"Missing credentials in .env: {', '.join(missing)}\n"
            "Edit 'kotak neo/.env' and fill in all required values."
        )

    COMMON_HEADERS["Authorization"] = ACCESS_TOKEN

    print("=" * 60)
    print("  Kotak Neo API - Connection")
    print("=" * 60)

    # ── TOTP generation ──────────────────────────────────────────────────────
    # If TOTP_SECRET is set → auto-generate (unattended bot mode)
    # If empty → fall back to manual prompt (semi-automatic mode)
    if TOTP_SECRET:
        totp = pyotp.TOTP(TOTP_SECRET).now()
        print(f"[TOTP] Auto-generated from secret: {totp}")
    else:
        print()
        print("  ⚠  TOTP_SECRET is not set in .env — switching to manual mode.")
        print("  Open your Kotak authenticator app and enter the 6-digit code.")
        print("  (To run fully unattended, register TOTP and add the secret to .env)")
        print()
        totp = input("  Enter TOTP code: ").strip()
        if not totp or not totp.isdigit() or len(totp) != 6:
            raise ValueError(f"Invalid TOTP entered: '{totp}'. Expected a 6-digit number.")

    # Step 2: Login with TOTP
    login_result = step2_login_with_totp(MOBILE_NUMBER, UCC, totp)

    # Step 3: Validate MPIN
    validate_result = step3_validate_mpin(
        login_result["view_token"],
        login_result["view_sid"],
        MPIN,
    )

    # server_id: prefer step2 login value (more reliable), fall back to step3
    server_id = login_result.get("hs_server_id") or validate_result.get("server_id", "")

    session = {
        "access_token": ACCESS_TOKEN,
        "trade_token":  validate_result["trade_token"],
        "trade_sid":    validate_result["trade_sid"],
        # HARDCODED: never use the API-returned baseUrl (internal server, DNS fails)
        "base_url":     API_BASE,
        "server_id":    server_id,
    }

    print("=" * 60)
    print("  ✓ Connected! Session ready for trading APIs.")
    print(f"  Base URL : {session['base_url']}")
    sid_ok = bool(session['server_id']) and '-' not in session['server_id']
    print(f"  Server ID: '{session['server_id']}'  ({'OK' if sid_ok else 'EMPTY or UUID — sId will be omitted from orders'})")
    print("=" * 60)

    return session


# ─── ENTRY POINT ─────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    try:
        session = connect()
        print(f"\n[TEST] Session keys: {list(session.keys())}")
        print(f"[TEST] base_url = {session['base_url']}")
        print(f"[TEST] trade_sid = {session['trade_sid'][:12]}...")
    except Exception as e:
        print(f"\n✗ Connection failed: {e}")
