"""Post-build: generate a fresh activation code, insert into dist database, write txt file.

Usage: python gen_activation.py <dist_dir>
  dist_dir = path to the dist/AI_News_Bot directory

This script:
1. Deletes any existing ai_news_bot.db in dist (fresh start)
2. Creates the database with all tables (same schema as database.py)
3. Generates a ZENITH-XXXX-XXXX activation code
4. Inserts it into the activation_codes table
5. Writes the code to activation_code.txt in the dist directory
"""
import os
import sys
import sqlite3
import secrets
import string
from datetime import datetime, timezone


def generate_code() -> str:
    chars = string.ascii_uppercase + string.digits
    part1 = ''.join(secrets.choice(chars) for _ in range(4))
    part2 = ''.join(secrets.choice(chars) for _ in range(4))
    return f"ZENITH-{part1}-{part2}"


# Full schema (must match database.py init_db)
SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS users (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    username TEXT UNIQUE NOT NULL,
    password_hash TEXT NOT NULL,
    created_at TEXT NOT NULL,
    is_admin INTEGER DEFAULT 0
);

CREATE TABLE IF NOT EXISTS sessions (
    token TEXT PRIMARY KEY,
    username TEXT NOT NULL,
    created_at TEXT NOT NULL,
    expires_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS activation_codes (
    code TEXT PRIMARY KEY,
    is_used INTEGER DEFAULT 0,
    used_by TEXT,
    used_at TEXT,
    created_at TEXT,
    note TEXT DEFAULT ''
);

CREATE TABLE IF NOT EXISTS settings (
    key TEXT PRIMARY KEY,
    value TEXT
);

CREATE TABLE IF NOT EXISTS feed_items (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    title TEXT NOT NULL,
    url TEXT UNIQUE NOT NULL,
    source TEXT,
    published TEXT,
    summary TEXT,
    ai_tier TEXT,
    ai_score INTEGER,
    ai_reason TEXT,
    fetched_at TEXT NOT NULL,
    pushed INTEGER DEFAULT 0,
    pushed_at TEXT,
    hash TEXT UNIQUE
);

CREATE TABLE IF NOT EXISTS push_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    title TEXT,
    url TEXT,
    tier TEXT,
    pushed_at TEXT NOT NULL,
    success INTEGER DEFAULT 0,
    error TEXT
);

CREATE TABLE IF NOT EXISTS feed_sources (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL,
    url TEXT NOT NULL,
    enabled INTEGER DEFAULT 1,
    category TEXT DEFAULT '',
    last_fetch TEXT,
    fetch_count INTEGER DEFAULT 0,
    error_count INTEGER DEFAULT 0,
    last_error TEXT
);
"""


def main():
    if len(sys.argv) < 2:
        print("Usage: python gen_activation.py <dist_dir>")
        sys.exit(1)

    dist_dir = sys.argv[1]
    db_path = os.path.join(dist_dir, "ai_news_bot.db")

    # Delete old database (fresh start for each build)
    if os.path.exists(db_path):
        os.remove(db_path)

    # Create fresh database with full schema
    conn = sqlite3.connect(db_path)
    conn.executescript(SCHEMA_SQL)

    # Generate activation code
    code = generate_code()
    created_at = datetime.now(timezone.utc).isoformat()
    conn.execute(
        "INSERT INTO activation_codes (code, is_used, created_at) VALUES (?, 0, ?)",
        (code, created_at)
    )
    conn.commit()
    conn.close()

    # Write activation code to txt file
    txt_path = os.path.join(dist_dir, "activation_code.txt")
    with open(txt_path, "w", encoding="utf-8") as f:
        f.write("AI News Bot - Activation Code\n")
        f.write("=" * 40 + "\n")
        f.write(f"\n{code}\n")
        f.write("\n" + "=" * 40 + "\n")
        f.write("Use this code to register your account.\n")

    print(f"[OK] Database created: {db_path}")
    print(f"[OK] Activation code: {code}")
    print(f"[OK] TXT file: {txt_path}")


if __name__ == "__main__":
    main()
