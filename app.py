from contextlib import asynccontextmanager
import base64
import csv
import hashlib
import hmac
import os
import re
import secrets

import psycopg
from dotenv import load_dotenv
from fastapi import FastAPI, Form, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from fastapi.templating import Jinja2Templates
from psycopg.rows import dict_row
from starlette.middleware.sessions import SessionMiddleware

load_dotenv()

EMAIL_CHANGE_NOTICE = "To change your email address, please submit a request to HelpDesk."
PHONE_PATTERN = re.compile(r"^\d{3}-\d{3}-\d{4}$")
PASSWORD_PATTERN = re.compile(r"^(?=.*[A-Z])(?=.*\d)(?=.*[^A-Za-z0-9]).{8,}$")
IS_PRODUCTION = os.getenv("APP_ENV", "development").lower() == "production"
SESSION_MAX_AGE = int(os.getenv("SESSION_MAX_AGE", "3600"))
SESSION_HTTPS_ONLY = (
    os.getenv("SESSION_HTTPS_ONLY", "true" if IS_PRODUCTION else "false").lower()
    == "true"
)
SESSION_SAME_SITE = "strict"


# ─── Database Helpers ─────────────────────────────────────────
def get_db():
    """Return a PostgreSQL connection with dict-style row access."""
    return psycopg.connect(DATABASE_URL, row_factory=dict_row)


def hash_legacy_password(plain: str) -> str:
    """Preserve the seeded SHA-256 format so CSV-loaded users can still log in."""
    return hashlib.sha256(plain.encode("utf-8")).hexdigest()


def hash_password(plain: str) -> str:
    """Use PBKDF2 for new password writes while keeping legacy logins compatible."""
    salt = os.urandom(16)
    digest = hashlib.pbkdf2_hmac("sha256", plain.encode("utf-8"), salt, 390000)
    return f"pbkdf2_sha256${base64.b64encode(salt).decode()}${base64.b64encode(digest).decode()}"


def verify_password(plain: str, stored: str) -> bool:
    """Support both seeded SHA-256 hashes and newly written PBKDF2 hashes."""
    if not stored:
        return False

    if stored.startswith("pbkdf2_sha256$"):
        try:
            _, salt_b64, digest_b64 = stored.split("$", 2)
            salt = base64.b64decode(salt_b64.encode("utf-8"))
            expected = base64.b64decode(digest_b64.encode("utf-8"))
        except (ValueError, base64.binascii.Error):
            return False

        candidate = hashlib.pbkdf2_hmac("sha256", plain.encode("utf-8"), salt, 390000)
        return hmac.compare_digest(candidate, expected)

    return hmac.compare_digest(hash_legacy_password(plain), stored)


def digits_only(value: str | None) -> str:
    """Reduce payment values to digits before hashing or extracting the last four digits."""
    return "".join(ch for ch in (value or "") if ch.isdigit())


def hash_sensitive_value(value: str) -> str:
    """Persist only keyed hashes for card identifiers so raw PANs are not recoverable from the DB."""
    secret = os.getenv("MASTER_KEY", "nittanyauction-dev-key").encode("utf-8")
    return hmac.new(secret, value.encode("utf-8"), hashlib.sha256).hexdigest()


def normalize_csv_value(value):
    """Strip whitespace and normalize empty strings to None for cleaner inserts."""
    if value is None:
        return None
    cleaned = value.strip()
    return cleaned or None


def create_table_if_missing(cur, table_name: str, create_sql: str) -> None:
    """Create a table only when it is absent, then allow incremental ALTER-based upgrades."""
    cur.execute(create_sql)


def ensure_column(cur, table_name: str, column_name: str, column_sql: str) -> None:
    """Use additive ALTERs so startup can upgrade an existing student database safely."""
    cur.execute(
        f"ALTER TABLE {table_name} ADD COLUMN IF NOT EXISTS {column_name} {column_sql};"
    )


# ─── Database Initialization ─────────────────────────────────
def init_db():
    """Create and incrementally upgrade the profile-related schema required by the UI."""
    with get_db() as conn:
        with conn.cursor() as cur:
            create_table_if_missing(
                cur,
                "Users",
                """
                CREATE TABLE IF NOT EXISTS Users (
                    email TEXT PRIMARY KEY,
                    password TEXT NOT NULL
                );
                """,
            )
            ensure_column(cur, "Users", "password", "TEXT")

            create_table_if_missing(
                cur,
                "Helpdesk",
                """
                CREATE TABLE IF NOT EXISTS Helpdesk (
                    email TEXT PRIMARY KEY,
                    position TEXT,
                    first_name TEXT,
                    last_name TEXT,
                    phone TEXT,
                    department TEXT,
                    staff_id TEXT,
                    FOREIGN KEY (email) REFERENCES Users(email)
                );
                """,
            )
            for column_name, column_sql in [
                ("position", "TEXT"),
                ("first_name", "TEXT"),
                ("last_name", "TEXT"),
                ("phone", "TEXT"),
                ("department", "TEXT"),
                ("staff_id", "TEXT"),
            ]:
                ensure_column(cur, "Helpdesk", column_name, column_sql)

            create_table_if_missing(
                cur,
                "Bidders",
                """
                CREATE TABLE IF NOT EXISTS Bidders (
                    email TEXT PRIMARY KEY,
                    first_name TEXT,
                    last_name TEXT,
                    phone TEXT,
                    age INTEGER,
                    home_address_id TEXT,
                    major TEXT,
                    annual_income NUMERIC(12, 2),
                    FOREIGN KEY (email) REFERENCES Users(email)
                );
                """,
            )
            for column_name, column_sql in [
                ("first_name", "TEXT"),
                ("last_name", "TEXT"),
                ("phone", "TEXT"),
                ("age", "INTEGER"),
                ("home_address_id", "TEXT"),
                ("major", "TEXT"),
                ("annual_income", "NUMERIC(12, 2)"),
            ]:
                ensure_column(cur, "Bidders", column_name, column_sql)

            create_table_if_missing(
                cur,
                "Sellers",
                """
                CREATE TABLE IF NOT EXISTS Sellers (
                    email TEXT PRIMARY KEY,
                    first_name TEXT,
                    last_name TEXT,
                    phone TEXT,
                    age INTEGER,
                    home_address_id TEXT,
                    major TEXT,
                    bank_routing_number TEXT,
                    bank_account_number TEXT,
                    balance NUMERIC(12, 2),
                    FOREIGN KEY (email) REFERENCES Users(email)
                );
                """,
            )
            for column_name, column_sql in [
                ("first_name", "TEXT"),
                ("last_name", "TEXT"),
                ("phone", "TEXT"),
                ("age", "INTEGER"),
                ("home_address_id", "TEXT"),
                ("major", "TEXT"),
                ("bank_routing_number", "TEXT"),
                ("bank_account_number", "TEXT"),
                ("balance", "NUMERIC(12, 2)"),
            ]:
                ensure_column(cur, "Sellers", column_name, column_sql)

            create_table_if_missing(
                cur,
                "Address",
                """
                CREATE TABLE IF NOT EXISTS Address (
                    address_id TEXT PRIMARY KEY,
                    zipcode TEXT NOT NULL,
                    street_num TEXT,
                    street_name TEXT
                );
                """,
            )
            for column_name, column_sql in [
                ("zipcode", "TEXT"),
                ("street_num", "TEXT"),
                ("street_name", "TEXT"),
            ]:
                ensure_column(cur, "Address", column_name, column_sql)

            create_table_if_missing(
                cur,
                "Zipcode_Info",
                """
                CREATE TABLE IF NOT EXISTS Zipcode_Info (
                    zipcode TEXT PRIMARY KEY,
                    city TEXT NOT NULL,
                    state TEXT NOT NULL
                );
                """,
            )
            for column_name, column_sql in [
                ("city", "TEXT"),
                ("state", "TEXT"),
            ]:
                ensure_column(cur, "Zipcode_Info", column_name, column_sql)

            create_table_if_missing(
                cur,
                "Credit_Cards",
                """
                CREATE TABLE IF NOT EXISTS Credit_Cards (
                    card_token TEXT PRIMARY KEY,
                    card_type TEXT,
                    expire_month INTEGER,
                    expire_year INTEGER,
                    owner_email TEXT,
                    last_four_digits TEXT,
                    card_number_hash TEXT,
                    FOREIGN KEY (owner_email) REFERENCES Users(email)
                );
                """,
            )
            for column_name, column_sql in [
                ("card_token", "TEXT"),
                ("card_type", "TEXT"),
                ("expire_month", "INTEGER"),
                ("expire_year", "INTEGER"),
                ("owner_email", "TEXT"),
                ("last_four_digits", "TEXT"),
                ("card_number_hash", "TEXT"),
            ]:
                ensure_column(cur, "Credit_Cards", column_name, column_sql)

            create_table_if_missing(
                cur,
                "Local_Vendors",
                """
                CREATE TABLE IF NOT EXISTS Local_Vendors (
                    email TEXT PRIMARY KEY,
                    business_name TEXT,
                    business_address_id TEXT,
                    customer_service_phone_number TEXT,
                    FOREIGN KEY (email) REFERENCES Users(email)
                );
                """,
            )
            for column_name, column_sql in [
                ("business_name", "TEXT"),
                ("business_address_id", "TEXT"),
                ("customer_service_phone_number", "TEXT"),
            ]:
                ensure_column(cur, "Local_Vendors", column_name, column_sql)

            create_table_if_missing(
                cur,
                "HelpDesk_Requests",
                """
                CREATE TABLE IF NOT EXISTS HelpDesk_Requests (
                    request_id SERIAL PRIMARY KEY,
                    requester_email TEXT NOT NULL,
                    request_type TEXT NOT NULL,
                    subject TEXT NOT NULL,
                    description TEXT,
                    status TEXT DEFAULT 'unassigned',
                    assigned_to TEXT,
                    category_name TEXT,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    completed_at TIMESTAMP,
                    FOREIGN KEY (requester_email) REFERENCES Users(email),
                    FOREIGN KEY (assigned_to) REFERENCES Helpdesk(email)
                );
                """,
            )
            for column_name, column_sql in [
                ("requester_email", "TEXT"),
                ("request_type", "TEXT"),
                ("subject", "TEXT"),
                ("description", "TEXT"),
                ("status", "TEXT DEFAULT 'unassigned'"),
                ("assigned_to", "TEXT"),
                ("category_name", "TEXT"),
                ("created_at", "TIMESTAMP DEFAULT CURRENT_TIMESTAMP"),
                ("completed_at", "TIMESTAMP"),
            ]:
                ensure_column(cur, "HelpDesk_Requests", column_name, column_sql)

        conn.commit()

    migrate_credit_card_storage()


def migrate_credit_card_storage():
    """Scrub plaintext card values from older databases and pivot to tokenized storage."""
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT column_name
                FROM information_schema.columns
                WHERE table_schema = 'public' AND table_name = 'credit_cards'
                """
            )
            columns = {row["column_name"] for row in cur.fetchall()}
            if not columns:
                return

            if "credit_card_num" in columns:
                cur.execute(
                    """
                    SELECT credit_card_num
                    FROM Credit_Cards
                    WHERE credit_card_num IS NOT NULL
                      AND (
                        card_token IS NULL
                        OR last_four_digits IS NULL
                        OR card_number_hash IS NULL
                      )
                    """
                )
                for row in cur.fetchall():
                    raw_value = row["credit_card_num"]
                    normalized = digits_only(raw_value)
                    if not normalized:
                        continue
                    token = hash_sensitive_value(normalized)
                    cur.execute(
                        """
                        UPDATE Credit_Cards
                        SET card_token = %s,
                            last_four_digits = %s,
                            card_number_hash = %s
                        WHERE credit_card_num = %s
                        """,
                        (token, normalized[-4:], token, raw_value),
                    )

                cur.execute(
                    "ALTER TABLE Credit_Cards DROP CONSTRAINT IF EXISTS credit_cards_pkey"
                )
                cur.execute(
                    """
                    ALTER TABLE Credit_Cards
                    ADD CONSTRAINT credit_cards_pkey PRIMARY KEY (card_token)
                    """
                )
                cur.execute(
                    "ALTER TABLE Credit_Cards DROP COLUMN IF EXISTS credit_card_num"
                )

            if "security_code" in columns:
                cur.execute("ALTER TABLE Credit_Cards DROP COLUMN IF EXISTS security_code")

        conn.commit()


# ─── CSV Data Population ─────────────────────────────────────
def load_users(cur, data_dir: str) -> None:
    """Seed users once so related tables can safely reference them by email."""
    cur.execute("SELECT COUNT(*) AS count FROM Users")
    if cur.fetchone()["count"] > 0:
        return

    users_file = os.path.join(data_dir, "Users.csv")
    if not os.path.exists(users_file):
        return

    with open(users_file, newline="", encoding="utf-8-sig") as csv_file:
        for row in csv.DictReader(csv_file):
            cur.execute(
                """
                INSERT INTO Users (email, password)
                VALUES (%s, %s)
                ON CONFLICT (email) DO NOTHING
                """,
                (
                    normalize_csv_value(row["email"]),
                    hash_legacy_password(normalize_csv_value(row["password"])),
                ),
            )


def load_table_from_rows(cur, table_name: str, rows: list[dict], insert_sql: str) -> None:
    """Skip reseeding populated tables so repeated startups remain idempotent."""
    cur.execute(f"SELECT COUNT(*) AS count FROM {table_name}")
    if cur.fetchone()["count"] > 0:
        return

    for row in rows:
        cur.execute(insert_sql, row)


def read_csv_rows(data_dir: str, filename: str) -> list[dict]:
    """Read a CSV file into normalized dictionaries for the custom importers below."""
    filepath = os.path.join(data_dir, filename)
    if not os.path.exists(filepath):
        return []

    with open(filepath, newline="", encoding="utf-8-sig") as csv_file:
        reader = csv.DictReader(csv_file)
        rows = []
        for row in reader:
            normalized_row = {
                key: normalize_csv_value(value) for key, value in row.items()
            }
            if filename == "Credit_Cards.csv":
                card_digits = digits_only(normalized_row.get("credit_card_num"))
                if card_digits:
                    token = hash_sensitive_value(card_digits)
                    normalized_row["card_token"] = token
                    normalized_row["last_four_digits"] = card_digits[-4:]
                    normalized_row["card_number_hash"] = token
                normalized_row.pop("credit_card_num", None)
                normalized_row.pop("security_code", None)
            rows.append(normalized_row)
        return rows


def populate_from_csv():
    """Load the dataset tables that power profile display and updates."""
    with get_db() as conn:
        with conn.cursor() as cur:
            data_dir = "NittanyAuctionDataset_v1"
            load_users(cur, data_dir)

            load_table_from_rows(
                cur,
                "Address",
                read_csv_rows(data_dir, "Address.csv"),
                """
                INSERT INTO Address (address_id, zipcode, street_num, street_name)
                VALUES (%(address_id)s, %(zipcode)s, %(street_num)s, %(street_name)s)
                ON CONFLICT (address_id) DO NOTHING
                """,
            )
            load_table_from_rows(
                cur,
                "Zipcode_Info",
                read_csv_rows(data_dir, "Zipcode_Info.csv"),
                """
                INSERT INTO Zipcode_Info (zipcode, city, state)
                VALUES (%(zipcode)s, %(city)s, %(state)s)
                ON CONFLICT (zipcode) DO NOTHING
                """,
            )
            load_table_from_rows(
                cur,
                "Bidders",
                read_csv_rows(data_dir, "Bidders.csv"),
                """
                INSERT INTO Bidders (
                    email, first_name, last_name, age, home_address_id, major, phone, annual_income
                )
                SELECT %(email)s, %(first_name)s, %(last_name)s, %(age)s, %(home_address_id)s,
                       %(major)s, NULL, NULL
                WHERE EXISTS (SELECT 1 FROM Users WHERE email = %(email)s)
                ON CONFLICT (email) DO NOTHING
                """,
            )
            load_table_from_rows(
                cur,
                "Sellers",
                read_csv_rows(data_dir, "Sellers.csv"),
                """
                INSERT INTO Sellers (
                    email, first_name, last_name, phone, age, home_address_id, major,
                    bank_routing_number, bank_account_number, balance
                )
                SELECT %(email)s, NULL, NULL, NULL, NULL, NULL, NULL,
                       %(bank_routing_number)s, %(bank_account_number)s, %(balance)s
                WHERE EXISTS (SELECT 1 FROM Users WHERE email = %(email)s)
                ON CONFLICT (email) DO NOTHING
                """,
            )
            load_table_from_rows(
                cur,
                "Helpdesk",
                read_csv_rows(data_dir, "Helpdesk.csv"),
                """
                INSERT INTO Helpdesk (
                    email, position, first_name, last_name, phone, department, staff_id
                )
                SELECT %(email)s, %(Position)s, NULL, NULL, NULL, NULL, NULL
                WHERE EXISTS (SELECT 1 FROM Users WHERE email = %(email)s)
                ON CONFLICT (email) DO NOTHING
                """,
            )
            load_table_from_rows(
                cur,
                "Credit_Cards",
                read_csv_rows(data_dir, "Credit_Cards.csv"),
                """
                INSERT INTO Credit_Cards (
                    card_token, card_type, expire_month, expire_year, owner_email,
                    last_four_digits, card_number_hash
                )
                SELECT %(card_token)s, %(card_type)s, %(expire_month)s, %(expire_year)s,
                       %(Owner_email)s, %(last_four_digits)s, %(card_number_hash)s
                WHERE EXISTS (SELECT 1 FROM Users WHERE email = %(Owner_email)s)
                ON CONFLICT (card_token) DO NOTHING
                """,
            )
            load_table_from_rows(
                cur,
                "Local_Vendors",
                read_csv_rows(data_dir, "Local_Vendors.csv"),
                """
                INSERT INTO Local_Vendors (
                    email, business_name, business_address_id, customer_service_phone_number
                )
                SELECT %(Email)s, %(Business_Name)s, %(Business_Address_ID)s,
                       %(Customer_Service_Phone_Number)s
                WHERE EXISTS (SELECT 1 FROM Users WHERE email = %(Email)s)
                ON CONFLICT (email) DO NOTHING
                """,
            )

        conn.commit()
        print("Database populated from CSV files.")


# ─── Startup Event ────────────────────────────────────────────
@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    populate_from_csv()
    yield


# ─── Session, Role, and Profile Helpers ──────────────────────
def require_login(request: Request):
    """Route helpers return a redirect instead of raising so templates stay simple."""
    email = request.session.get("email")
    if not email:
        return None, RedirectResponse(url="/", status_code=303)
    return email, None


def get_user_role(email: str, conn) -> str:
    """Determine the first matching role table for the current authenticated user."""
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM Helpdesk WHERE email = %s", (email,))
        if cur.fetchone():
            return "helpdesk"

        cur.execute("SELECT 1 FROM Sellers WHERE email = %s", (email,))
        if cur.fetchone():
            return "seller"

        cur.execute("SELECT 1 FROM Bidders WHERE email = %s", (email,))
        if cur.fetchone():
            return "bidder"

    return "unknown"


def get_zipcode_details(zipcode: str, cur):
    """City and state are derived from zipcode so users cannot submit conflicting address data."""
    cur.execute(
        "SELECT zipcode, city, state FROM Zipcode_Info WHERE zipcode = %s",
        (zipcode,),
    )
    return cur.fetchone()


def mask_account_number(account_number: str | None) -> str:
    """Expose only the last four digits for sensitive banking and payment displays."""
    if not account_number:
        return "Not provided"

    visible = account_number[-4:]
    return f"{'•' * max(len(account_number) - 4, 0)}{visible}"


def format_expiration(month: int | None, year: int | None) -> str:
    if month is None or year is None:
        return "N/A"
    return f"{int(month):02d}/{year}"


def build_address_payload(address_row, zipcode_row):
    """Flatten address and zipcode data for template rendering and form re-display."""
    return {
        "address_id": address_row["address_id"] if address_row else None,
        "street_num": address_row["street_num"] if address_row else "",
        "street_name": address_row["street_name"] if address_row else "",
        "zipcode": address_row["zipcode"] if address_row else "",
        "city": zipcode_row["city"] if zipcode_row else "",
        "state": zipcode_row["state"] if zipcode_row else "",
    }


def get_profile_context(email: str, conn):
    """Assemble one render-ready object so GET and validation failures share the same template path."""
    role = get_user_role(email, conn)

    with conn.cursor() as cur:
        cur.execute("SELECT email FROM Users WHERE email = %s", (email,))
        user = cur.fetchone()
        if not user:
            return None

        profile = None
        address = build_address_payload(None, None)
        vendor = None
        payment_methods = []

        if role == "bidder":
            cur.execute("SELECT * FROM Bidders WHERE email = %s", (email,))
            profile = cur.fetchone()
            if profile and profile["home_address_id"]:
                cur.execute(
                    "SELECT * FROM Address WHERE address_id = %s",
                    (profile["home_address_id"],),
                )
                address_row = cur.fetchone()
                zipcode_row = None
                if address_row:
                    zipcode_row = get_zipcode_details(address_row["zipcode"], cur)
                address = build_address_payload(address_row, zipcode_row)

            cur.execute(
                """
                SELECT last_four_digits, card_type, expire_month, expire_year
                FROM Credit_Cards
                WHERE owner_email = %s
                ORDER BY expire_year, expire_month, card_token
                """,
                (email,),
            )
            payment_methods = [
                {
                    "card_type": (row["card_type"] or "").strip() or "Card",
                    "masked_number": f"••••••••••••{row['last_four_digits'] or '0000'}",
                    "expiration": format_expiration(row["expire_month"], row["expire_year"]),
                }
                for row in cur.fetchall()
            ]

        elif role == "seller":
            cur.execute("SELECT * FROM Sellers WHERE email = %s", (email,))
            profile = cur.fetchone()
            if profile:
                profile["masked_bank_account"] = mask_account_number(
                    profile.get("bank_account_number")
                )
            if profile and profile["home_address_id"]:
                cur.execute(
                    "SELECT * FROM Address WHERE address_id = %s",
                    (profile["home_address_id"],),
                )
                address_row = cur.fetchone()
                zipcode_row = None
                if address_row:
                    zipcode_row = get_zipcode_details(address_row["zipcode"], cur)
                address = build_address_payload(address_row, zipcode_row)

            cur.execute("SELECT * FROM Local_Vendors WHERE email = %s", (email,))
            vendor = cur.fetchone()
            if vendor and vendor["business_address_id"]:
                cur.execute(
                    "SELECT * FROM Address WHERE address_id = %s",
                    (vendor["business_address_id"],),
                )
                vendor_address_row = cur.fetchone()
                zipcode_row = None
                if vendor_address_row:
                    zipcode_row = get_zipcode_details(vendor_address_row["zipcode"], cur)
                vendor["address"] = build_address_payload(vendor_address_row, zipcode_row)
            elif vendor:
                vendor["address"] = build_address_payload(None, None)

        elif role == "helpdesk":
            cur.execute("SELECT * FROM Helpdesk WHERE email = %s", (email,))
            profile = cur.fetchone()

        return {
            "user": user,
            "role": role,
            "profile": profile or {},
            "address": address,
            "vendor": vendor,
            "payment_methods": payment_methods,
        }


def merge_profile_form_data(profile_context, form_data: dict):
    """Render failed submissions back to the user without discarding what they typed."""
    merged = {
        "role": profile_context["role"],
        "user": profile_context["user"],
        "payment_methods": profile_context["payment_methods"],
        "vendor": profile_context["vendor"],
        "profile": dict(profile_context["profile"]),
        "address": dict(profile_context["address"]),
    }

    for field in ["first_name", "last_name", "phone", "age", "major", "annual_income"]:
        if field in form_data:
            merged["profile"][field] = form_data.get(field)

    for field in ["bank_routing_number", "bank_account_number"]:
        if field in form_data:
            merged["profile"][field] = form_data.get(field)

    for field in ["street_num", "street_name", "zipcode", "city", "state"]:
        if field in form_data:
            merged["address"][field] = form_data.get(field)

    if merged["vendor"]:
        merged["vendor"] = dict(merged["vendor"])
        merged["vendor"]["address"] = dict(merged["vendor"].get("address") or {})
    elif any(
        form_data.get(field)
        for field in [
            "business_name",
            "customer_service_phone_number",
            "vendor_street_num",
            "vendor_street_name",
            "vendor_zipcode",
        ]
    ):
        merged["vendor"] = {
            "business_name": "",
            "customer_service_phone_number": "",
            "address": {
                "street_num": "",
                "street_name": "",
                "zipcode": "",
                "city": "",
                "state": "",
            },
        }

    if merged["vendor"]:
        for field in ["business_name", "customer_service_phone_number"]:
            if field in form_data:
                merged["vendor"][field] = form_data.get(field)
        for field in [
            "vendor_street_num",
            "vendor_street_name",
            "vendor_zipcode",
            "vendor_city",
            "vendor_state",
        ]:
            if field in form_data:
                key = field.replace("vendor_", "")
                merged["vendor"]["address"][key] = form_data.get(field)

    return merged


def validate_profile_form(role: str, email: str, form_data: dict, cur):
    """Keep role-specific business rules in one place before any multi-table updates occur."""
    errors = {}
    cleaned = {}

    posted_email = normalize_csv_value(form_data.get("email"))
    if posted_email and posted_email != email:
        errors["email"] = EMAIL_CHANGE_NOTICE

    for field in ["first_name", "last_name"]:
        value = normalize_csv_value(form_data.get(field))
        if role in {"bidder", "seller", "helpdesk"} and not value:
            errors[field] = f"{field.replace('_', ' ').title()} is required."
        cleaned[field] = value

    phone = normalize_csv_value(form_data.get("phone"))
    if phone and not PHONE_PATTERN.fullmatch(phone):
        errors["phone"] = "Phone must be in XXX-XXX-XXXX format."
    cleaned["phone"] = phone

    age = normalize_csv_value(form_data.get("age"))
    if age:
        if not age.isdigit():
            errors["age"] = "Age must be a whole number."
        else:
            age_value = int(age)
            if age_value <= 0 or age_value > 120:
                errors["age"] = "Age must be between 1 and 120."
            cleaned["age"] = age_value
    else:
        cleaned["age"] = None

    cleaned["major"] = normalize_csv_value(form_data.get("major"))
    if role in {"bidder", "seller"} and not cleaned["major"]:
        errors["major"] = "Major is required."

    income = normalize_csv_value(form_data.get("annual_income"))
    if income:
        try:
            income_value = float(income)
            if income_value < 0:
                raise ValueError
            cleaned["annual_income"] = income_value
        except ValueError:
            errors["annual_income"] = "Annual income must be a non-negative number."
    else:
        cleaned["annual_income"] = None

    street_num = normalize_csv_value(form_data.get("street_num"))
    street_name = normalize_csv_value(form_data.get("street_name"))
    zipcode = normalize_csv_value(form_data.get("zipcode"))
    if role in {"bidder", "seller"}:
        if not street_num:
            errors["street_num"] = "Street number is required."
        if not street_name:
            errors["street_name"] = "Street name is required."
        if not zipcode:
            errors["zipcode"] = "Zipcode is required."

    zipcode_row = None
    if zipcode:
        zipcode_row = get_zipcode_details(zipcode, cur)
        if not zipcode_row:
            errors["zipcode"] = "Zipcode must exist in Zipcode_Info."
    cleaned["address"] = {
        "street_num": street_num,
        "street_name": street_name,
        "zipcode": zipcode,
        "zipcode_row": zipcode_row,
    }

    if role == "seller":
        routing = normalize_csv_value(form_data.get("bank_routing_number"))
        account = normalize_csv_value(form_data.get("bank_account_number"))
        if not routing:
            errors["bank_routing_number"] = "Bank routing number is required."
        if not account:
            errors["bank_account_number"] = "Bank account number is required."
        cleaned["bank_routing_number"] = routing
        cleaned["bank_account_number"] = account

    if role == "helpdesk":
        cleaned["department"] = normalize_csv_value(form_data.get("department"))
        cleaned["position"] = normalize_csv_value(form_data.get("position"))

    if role == "seller" and normalize_csv_value(form_data.get("business_name")) is not None:
        business_name = normalize_csv_value(form_data.get("business_name"))
        customer_phone = normalize_csv_value(form_data.get("customer_service_phone_number"))
        vendor_street_num = normalize_csv_value(form_data.get("vendor_street_num"))
        vendor_street_name = normalize_csv_value(form_data.get("vendor_street_name"))
        vendor_zipcode = normalize_csv_value(form_data.get("vendor_zipcode"))

        if business_name and not vendor_zipcode:
            errors["vendor_zipcode"] = "Vendor zipcode is required when business info is provided."

        vendor_zipcode_row = None
        if vendor_zipcode:
            vendor_zipcode_row = get_zipcode_details(vendor_zipcode, cur)
            if not vendor_zipcode_row:
                errors["vendor_zipcode"] = "Vendor zipcode must exist in Zipcode_Info."

        if customer_phone and not PHONE_PATTERN.fullmatch(customer_phone):
            errors["customer_service_phone_number"] = "Customer service phone must be in XXX-XXX-XXXX format."

        cleaned["vendor"] = {
            "business_name": business_name,
            "customer_service_phone_number": customer_phone,
            "street_num": vendor_street_num,
            "street_name": vendor_street_name,
            "zipcode": vendor_zipcode,
            "zipcode_row": vendor_zipcode_row,
        }

    return cleaned, errors


def validate_password_change(current_password: str, new_password: str, confirm_password: str, stored_hash: str):
    """Reject common password mistakes before writing a new PBKDF2 hash."""
    errors = {}

    if not verify_password(current_password, stored_hash):
        errors["current_password"] = "Current password is incorrect."

    if new_password != confirm_password:
        errors["confirm_password"] = "New password and confirmation must match."

    if current_password and new_password and current_password == new_password:
        errors["new_password"] = "New password must be different from the current password."

    if not PASSWORD_PATTERN.fullmatch(new_password or ""):
        errors["new_password"] = (
            "Password must be at least 8 characters and include an uppercase letter, "
            "a number, and a special character."
        )

    return errors


def upsert_address(cur, address_id: str | None, street_num: str, street_name: str, zipcode: str) -> str:
    """Reuse existing address ids when present; otherwise create one for newly completed profiles."""
    new_address_id = address_id or secrets.token_hex(16)
    cur.execute(
        """
        INSERT INTO Address (address_id, street_num, street_name, zipcode)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (address_id) DO UPDATE SET
            street_num = EXCLUDED.street_num,
            street_name = EXCLUDED.street_name,
            zipcode = EXCLUDED.zipcode
        """,
        (new_address_id, street_num, street_name, zipcode),
    )
    return new_address_id


def role_label(role: str) -> str:
    return {
        "bidder": "Bidder",
        "seller": "Seller",
        "helpdesk": "HelpDesk",
    }.get(role, "User")


def render_dashboard(request: Request, email: str, role: str, message: str | None = None):
    return templates.TemplateResponse(
        request,
        "dashboard.html",
        {
            "request": request,
            "email": email,
            "role": role,
            "role_label": role_label(role),
            "message": message,
        },
    )


def render_profile_page(
    request: Request,
    profile_context: dict,
    profile_errors: dict | None = None,
    password_errors: dict | None = None,
    success_message: str | None = None,
    password_success: str | None = None,
):
    """Share one render path for GET, failed updates, and failed password changes."""
    return templates.TemplateResponse(
        request,
        "profile.html",
        {
            "request": request,
            "profile_context": profile_context,
            "email_change_notice": EMAIL_CHANGE_NOTICE,
            "profile_errors": profile_errors or {},
            "password_errors": password_errors or {},
            "success_message": success_message,
            "password_success": password_success,
        },
    )


# ─── App Setup ────────────────────────────────────────────────
app = FastAPI(lifespan=lifespan)
templates = Jinja2Templates(directory="templates")
app.add_middleware(
    SessionMiddleware,
    secret_key=os.getenv("MASTER_KEY"),
    max_age=SESSION_MAX_AGE,
    same_site=SESSION_SAME_SITE,
    https_only=SESSION_HTTPS_ONLY,
)
DATABASE_URL = (
    f"postgresql://{os.getenv('DATABASE_USER')}:{os.getenv('DATABASE_PASSWORD')}"
    "@localhost:5432/NittanyAuction"
)


# ─── Routes ───────────────────────────────────────────────────
@app.get("/", response_class=HTMLResponse)
def login_page(request: Request):
    return templates.TemplateResponse(request, "login.html", {"request": request})


@app.post("/login")
async def login(request: Request, email: str = Form(...), password: str = Form(...)):
    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT email, password FROM Users WHERE email = %s", (email,))
            user = cur.fetchone()

            if not user or not verify_password(password, user["password"]):
                return templates.TemplateResponse(
                    request,
                    "login.html",
                    {"request": request, "error": "Invalid email or password."},
                    status_code=401,
                )

            role = get_user_role(email, conn)

    request.session["email"] = email
    request.session["role"] = role
    return RedirectResponse(url="/dashboard", status_code=303)


@app.get("/dashboard", response_class=HTMLResponse)
def dashboard(request: Request):
    email, redirect_response = require_login(request)
    if redirect_response:
        return redirect_response

    role = request.session.get("role") or "unknown"
    message = None
    if request.query_params.get("updated") == "profile":
        message = "Profile updated successfully."
    elif request.query_params.get("updated") == "password":
        message = "Password updated successfully."

    return render_dashboard(request, email, role, message)


@app.get("/profile", response_class=HTMLResponse)
def profile_page(request: Request):
    email, redirect_response = require_login(request)
    if redirect_response:
        return redirect_response

    with get_db() as conn:
        profile_context = get_profile_context(email, conn)

    if not profile_context:
        request.session.clear()
        return RedirectResponse(url="/", status_code=303)

    return render_profile_page(request, profile_context)


@app.post("/profile/update", response_class=HTMLResponse)
async def update_profile(
    request: Request,
    email: str = Form(""),
    first_name: str = Form(""),
    last_name: str = Form(""),
    phone: str = Form(""),
    age: str = Form(""),
    major: str = Form(""),
    annual_income: str = Form(""),
    street_num: str = Form(""),
    street_name: str = Form(""),
    zipcode: str = Form(""),
    bank_routing_number: str = Form(""),
    bank_account_number: str = Form(""),
    department: str = Form(""),
    position: str = Form(""),
    business_name: str = Form(""),
    customer_service_phone_number: str = Form(""),
    vendor_street_num: str = Form(""),
    vendor_street_name: str = Form(""),
    vendor_zipcode: str = Form(""),
):
    session_email, redirect_response = require_login(request)
    if redirect_response:
        return redirect_response

    form_data = {
        "email": email,
        "first_name": first_name,
        "last_name": last_name,
        "phone": phone,
        "age": age,
        "major": major,
        "annual_income": annual_income,
        "street_num": street_num,
        "street_name": street_name,
        "zipcode": zipcode,
        "bank_routing_number": bank_routing_number,
        "bank_account_number": bank_account_number,
        "department": department,
        "position": position,
        "business_name": business_name,
        "customer_service_phone_number": customer_service_phone_number,
        "vendor_street_num": vendor_street_num,
        "vendor_street_name": vendor_street_name,
        "vendor_zipcode": vendor_zipcode,
    }

    with get_db() as conn:
        profile_context = get_profile_context(session_email, conn)
        role = profile_context["role"]

        with conn.cursor() as cur:
            cleaned, errors = validate_profile_form(role, session_email, form_data, cur)
            if errors:
                merged = merge_profile_form_data(profile_context, form_data)
                if cleaned["address"]["zipcode_row"]:
                    merged["address"]["city"] = cleaned["address"]["zipcode_row"]["city"]
                    merged["address"]["state"] = cleaned["address"]["zipcode_row"]["state"]
                if cleaned.get("vendor", {}).get("zipcode_row") and merged.get("vendor"):
                    merged["vendor"]["address"]["city"] = cleaned["vendor"]["zipcode_row"]["city"]
                    merged["vendor"]["address"]["state"] = cleaned["vendor"]["zipcode_row"]["state"]
                return render_profile_page(request, merged, profile_errors=errors)

            if role == "bidder":
                address_id = upsert_address(
                    cur,
                    profile_context["address"]["address_id"],
                    cleaned["address"]["street_num"],
                    cleaned["address"]["street_name"],
                    cleaned["address"]["zipcode"],
                )
                cur.execute(
                    """
                    UPDATE Bidders
                    SET first_name = %s,
                        last_name = %s,
                        phone = %s,
                        age = %s,
                        major = %s,
                        annual_income = %s,
                        home_address_id = %s
                    WHERE email = %s
                    """,
                    (
                        cleaned["first_name"],
                        cleaned["last_name"],
                        cleaned["phone"],
                        cleaned["age"],
                        cleaned["major"],
                        cleaned["annual_income"],
                        address_id,
                        session_email,
                    ),
                )

            elif role == "seller":
                address_id = upsert_address(
                    cur,
                    profile_context["address"]["address_id"],
                    cleaned["address"]["street_num"],
                    cleaned["address"]["street_name"],
                    cleaned["address"]["zipcode"],
                )
                cur.execute(
                    """
                    UPDATE Sellers
                    SET first_name = %s,
                        last_name = %s,
                        phone = %s,
                        age = %s,
                        major = %s,
                        bank_routing_number = %s,
                        bank_account_number = %s,
                        home_address_id = %s
                    WHERE email = %s
                    """,
                    (
                        cleaned["first_name"],
                        cleaned["last_name"],
                        cleaned["phone"],
                        cleaned["age"],
                        cleaned["major"],
                        cleaned["bank_routing_number"],
                        cleaned["bank_account_number"],
                        address_id,
                        session_email,
                    ),
                )

                if profile_context["vendor"] or cleaned.get("vendor", {}).get("business_name"):
                    vendor_clean = cleaned.get("vendor", {})
                    vendor_address_id = None
                    if (
                        vendor_clean.get("street_num")
                        or vendor_clean.get("street_name")
                        or vendor_clean.get("zipcode")
                    ):
                        existing_vendor_address = (
                            profile_context["vendor"]["address"]["address_id"]
                            if profile_context["vendor"] and profile_context["vendor"].get("address")
                            else None
                        )
                        vendor_address_id = upsert_address(
                            cur,
                            existing_vendor_address,
                            vendor_clean.get("street_num"),
                            vendor_clean.get("street_name"),
                            vendor_clean.get("zipcode"),
                        )

                    cur.execute(
                        """
                        INSERT INTO Local_Vendors (
                            email, business_name, business_address_id, customer_service_phone_number
                        )
                        VALUES (%s, %s, %s, %s)
                        ON CONFLICT (email) DO UPDATE SET
                            business_name = EXCLUDED.business_name,
                            business_address_id = EXCLUDED.business_address_id,
                            customer_service_phone_number = EXCLUDED.customer_service_phone_number
                        """,
                        (
                            session_email,
                            vendor_clean.get("business_name"),
                            vendor_address_id,
                            vendor_clean.get("customer_service_phone_number"),
                        ),
                    )

            elif role == "helpdesk":
                cur.execute(
                    """
                    UPDATE Helpdesk
                    SET first_name = %s,
                        last_name = %s,
                        phone = %s,
                        department = %s,
                        position = %s
                    WHERE email = %s
                    """,
                    (
                        cleaned["first_name"],
                        cleaned["last_name"],
                        cleaned["phone"],
                        cleaned["department"],
                        cleaned["position"],
                        session_email,
                    ),
                )

        conn.commit()

    return RedirectResponse(url="/profile?updated=profile", status_code=303)


@app.post("/profile/change-password", response_class=HTMLResponse)
async def change_password(
    request: Request,
    current_password: str = Form(""),
    new_password: str = Form(""),
    confirm_password: str = Form(""),
):
    email, redirect_response = require_login(request)
    if redirect_response:
        return redirect_response

    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT password FROM Users WHERE email = %s", (email,))
            user = cur.fetchone()
            profile_context = get_profile_context(email, conn)
            errors = validate_password_change(
                current_password,
                new_password,
                confirm_password,
                user["password"],
            )
            if errors:
                return render_profile_page(request, profile_context, password_errors=errors)

            cur.execute(
                "UPDATE Users SET password = %s WHERE email = %s",
                (hash_password(new_password), email),
            )
        conn.commit()

    return RedirectResponse(url="/profile?updated=password", status_code=303)


@app.get("/logout")
async def logout(request: Request):
    request.session.clear()
    return RedirectResponse(url="/", status_code=303)


# ─── HelpDesk Routes ──────────────────────────────────────────
@app.get("/helpdesk", response_class=HTMLResponse)
def helpdesk_dashboard(request: Request):
    """HelpDesk staff dashboard - view pending and assigned requests"""
    email, redirect_response = require_login(request)
    if redirect_response:
        return redirect_response

    with get_db() as conn:
        with conn.cursor() as cur:
            # Verify user is HelpDesk staff
            cur.execute("SELECT 1 FROM Helpdesk WHERE email = %s", (email,))
            if not cur.fetchone():
                return RedirectResponse(url="/dashboard", status_code=303)

            # Get unassigned requests (assigned to helpdeskteam@lsu.edu)
            cur.execute(
                """
                SELECT * FROM HelpDesk_Requests
                WHERE status IN ('unassigned', 'open')
                ORDER BY created_at DESC
                """,
            )
            unassigned_requests = cur.fetchall()

            # Get requests assigned to this staff member
            cur.execute(
                """
                SELECT * FROM HelpDesk_Requests
                WHERE assigned_to = %s AND status != 'completed'
                ORDER BY created_at DESC
                """,
                (email,),
            )
            assigned_requests = cur.fetchall()

    return templates.TemplateResponse(
        request,
        "helpdesk_dashboard.html",
        {
            "request": request,
            "email": email,
            "unassigned_requests": unassigned_requests or [],
            "assigned_requests": assigned_requests or [],
        },
    )


@app.post("/helpdesk/claim")
async def claim_request(request: Request, request_id: str = Form(...)):
    """HelpDesk staff claims an unassigned request"""
    email, redirect_response = require_login(request)
    if redirect_response:
        return redirect_response

    with get_db() as conn:
        with conn.cursor() as cur:
            # Verify user is HelpDesk staff
            cur.execute("SELECT 1 FROM Helpdesk WHERE email = %s", (email,))
            if not cur.fetchone():
                return RedirectResponse(url="/dashboard", status_code=303)

            # Claim the request
            cur.execute(
                """
                UPDATE HelpDesk_Requests
                SET assigned_to = %s, status = 'open'
                WHERE request_id = %s AND status IN ('unassigned', 'open')
                """,
                (email, request_id),
            )

        conn.commit()

    return RedirectResponse(url="/helpdesk", status_code=303)


@app.post("/helpdesk/complete")
async def complete_request(request: Request, request_id: str = Form(...)):
    """HelpDesk staff marks request as completed"""
    email, redirect_response = require_login(request)
    if redirect_response:
        return redirect_response

    with get_db() as conn:
        with conn.cursor() as cur:
            # Verify user is HelpDesk staff and this is their request
            cur.execute("SELECT 1 FROM Helpdesk WHERE email = %s", (email,))
            if not cur.fetchone():
                return RedirectResponse(url="/dashboard", status_code=303)

            cur.execute(
                """
                SELECT request_type, category_name FROM HelpDesk_Requests
                WHERE request_id = %s AND assigned_to = %s
                """,
                (request_id, email),
            )
            req = cur.fetchone()

            if not req:
                return RedirectResponse(url="/helpdesk", status_code=303)

            # If this was an "add category" request, create the category
            if req["request_type"] == "add_category" and req["category_name"]:
                # Just a placeholder - actual category creation would go here
                pass

            # Mark request as completed
            cur.execute(
                """
                UPDATE HelpDesk_Requests
                SET status = 'completed', completed_at = CURRENT_TIMESTAMP
                WHERE request_id = %s
                """,
                (request_id,),
            )

        conn.commit()

    return RedirectResponse(url="/helpdesk", status_code=303)


@app.get("/requests", response_class=HTMLResponse)
def my_requests(request: Request):
    """User's submitted HelpDesk requests"""
    email, redirect_response = require_login(request)
    if redirect_response:
        return redirect_response

    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT * FROM HelpDesk_Requests
                WHERE requester_email = %s
                ORDER BY created_at DESC
                """,
                (email,),
            )
            requests_list = cur.fetchall()

    return templates.TemplateResponse(
        request,
        "my_requests.html",
        {
            "request": request,
            "email": email,
            "requests": requests_list or [],
        },
    )


@app.get("/requests/new", response_class=HTMLResponse)
def new_request_form(request: Request):
    """Form to submit a new HelpDesk request"""
    email, redirect_response = require_login(request)
    if redirect_response:
        return redirect_response

    return templates.TemplateResponse(
        request,
        "request_form.html",
        {
            "request": request,
            "email": email,
        },
    )


@app.post("/requests/new")
async def submit_request(
    request: Request,
    request_type: str = Form(...),
    subject: str = Form(...),
    description: str = Form(""),
    category_name: str = Form(""),
):
    """Submit a new HelpDesk request"""
    email, redirect_response = require_login(request)
    if redirect_response:
        return redirect_response

    with get_db() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO HelpDesk_Requests
                (requester_email, request_type, subject, description, status, assigned_to, category_name)
                VALUES (%s, %s, %s, %s, 'unassigned', 'helpdeskteam@lsu.edu', %s)
                """,
                (email, request_type, subject, description, category_name if request_type == "add_category" else None),
            )

        conn.commit()

    return RedirectResponse(url="/requests?submitted=true", status_code=303)
