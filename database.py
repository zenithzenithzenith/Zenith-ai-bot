import sqlite3
import hashlib
import hmac
import secrets
import sys
from datetime import datetime, timezone
import os

# PyInstaller 打包后 __file__ 指向临时解压目录，必须用 sys.executable 定位 exe 所在路径
if getattr(sys, 'frozen', False):
    DB_PATH = os.path.join(os.path.dirname(sys.executable), "ai_news_bot.db")
else:
    DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "ai_news_bot.db")


def get_db():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    """初始化 SQLite 数据库表结构"""
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("""
        CREATE TABLE IF NOT EXISTS runs (
            id TEXT PRIMARY KEY,
            created_at TEXT,
            source_count INTEGER,
            fetched_count INTEGER,
            raw_count INTEGER,
            filtered_count INTEGER,
            t1_count INTEGER,
            t2_count INTEGER,
            token_used INTEGER,
            status TEXT
        )
        """)

        # 迁移：为旧表补充 raw_count 列
        try:
            cursor.execute("ALTER TABLE runs ADD COLUMN raw_count INTEGER DEFAULT 0")
        except Exception:
            pass

        # 迁移：为 runs 表补充 limit_warnings 列
        try:
            cursor.execute("ALTER TABLE runs ADD COLUMN limit_warnings TEXT DEFAULT ''")
        except Exception:
            pass

        # 迁移：为 runs 表补充 model 列（记录每次运行实际使用的 LLM 模型名）
        try:
            cursor.execute("ALTER TABLE runs ADD COLUMN model TEXT DEFAULT ''")
        except Exception:
            pass

        cursor.execute("""
        CREATE TABLE IF NOT EXISTS articles (
            id TEXT PRIMARY KEY,
            run_id TEXT,
            url TEXT,
            title TEXT,
            published_at TEXT,
            summary TEXT,
            tier TEXT,
            source_name TEXT,
            created_at TEXT,
            FOREIGN KEY (run_id) REFERENCES runs(id)
        )
        """)

        cursor.execute("""
        CREATE TABLE IF NOT EXISTS dedup (
            url_hash TEXT PRIMARY KEY,
            url TEXT,
            title TEXT,
            added_at TEXT,
            tier TEXT
        )
        """)

        try:
            cursor.execute("ALTER TABLE dedup ADD COLUMN tier TEXT")
        except Exception:
            pass

        cursor.execute("""
        CREATE TABLE IF NOT EXISTS settings (
            key TEXT PRIMARY KEY,
            value TEXT
        )
        """)

        # ── 一次性迁移：将旧记录中 tier 为 NULL 或空串的统一设为 'T2' ──
        try:
            cursor.execute("UPDATE dedup SET tier = 'T2' WHERE tier IS NULL OR tier = ''")
            migrated = cursor.rowcount
            if migrated > 0:
                import logging
                logging.getLogger("database").info(f"去重库迁移: {migrated} 条旧记录 tier NULL→'T2'")
        except Exception:
            pass

        # ── 一次性迁移：从 articles 表同步正确的 tier 到 dedup 表（T1 升级 T2）──
        try:
            cursor.execute("""
                UPDATE dedup SET tier = 'T1'
                WHERE tier = 'T2'
                AND url IN (SELECT url FROM articles WHERE tier = 'T1')
            """)
            upgraded = cursor.rowcount
            if upgraded > 0:
                import logging
                logging.getLogger("database").info(f"去重库迁移: {upgraded} 条记录 T2→T1（从 articles 同步）")
        except Exception:
            pass

        # ── 用户表 ──
        cursor.execute("""
        CREATE TABLE IF NOT EXISTS users (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            username TEXT UNIQUE NOT NULL,
            password_hash TEXT NOT NULL,
            created_at TEXT NOT NULL
        )
        """)

        # ── 激活码表 ──
        cursor.execute("""
        CREATE TABLE IF NOT EXISTS activation_codes (
            code TEXT PRIMARY KEY,
            is_used INTEGER DEFAULT 0,
            used_by TEXT DEFAULT NULL,
            used_at TEXT DEFAULT NULL,
            created_at TEXT NOT NULL,
            note TEXT DEFAULT ''
        )
        """)

        # 迁移：为旧数据库添加 note 列（如果不存在）
        cursor.execute("PRAGMA table_info(activation_codes)")
        columns = [row[1] for row in cursor.fetchall()]
        if "note" not in columns:
            cursor.execute("ALTER TABLE activation_codes ADD COLUMN note TEXT DEFAULT ''")

        conn.commit()


def get_md5(text: str) -> str:
    """计算字符串 MD5 哈希"""
    return hashlib.md5(text.encode("utf-8")).hexdigest()


def create_run(run_id: str, source_count: int, model: str = ""):
    """创建一条运行记录，status=running"""
    created_at = datetime.now(timezone.utc).isoformat()
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("""
        INSERT INTO runs (id, created_at, source_count, fetched_count, raw_count, filtered_count, t1_count, t2_count, token_used, status, model)
        VALUES (?, ?, ?, 0, 0, 0, 0, 0, 0, 'running', ?)
        """, (run_id, created_at, source_count, model))
        conn.commit()


def update_run(run_id: str, **kwargs):
    """更新运行记录任意字段"""
    if not kwargs:
        return
    fields = []
    values = []
    for k, v in kwargs.items():
        fields.append(f"{k} = ?")
        values.append(v)
    values.append(run_id)
    query = f"UPDATE runs SET {', '.join(fields)} WHERE id = ?"
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute(query, values)
        conn.commit()


def get_run(run_id: str) -> dict | None:
    """获取单条运行记录，补全 run_id 字段"""
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM runs WHERE id = ?", (run_id,))
        row = cursor.fetchone()
        if not row:
            return None
        res = dict(row)
        res["run_id"] = res["id"]
        return res


def insert_article(article_dict: dict):
    """插入文章，基于 id/url_hash 去重，避免重复抛出异常"""
    url = article_dict.get("url", "")
    art_id = article_dict.get("id") or get_md5(url)
    run_id = article_dict.get("run_id", "")
    title = article_dict.get("title", "")
    published_at = article_dict.get("published_at", "")
    summary = article_dict.get("summary", None)
    tier = article_dict.get("tier", None)
    source_name = article_dict.get("source_name", "")
    created_at = article_dict.get("created_at") or datetime.now(timezone.utc).isoformat()

    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("""
        INSERT INTO articles (id, run_id, url, title, published_at, summary, tier, source_name, created_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(id) DO UPDATE SET
            run_id = excluded.run_id,
            title = excluded.title,
            published_at = excluded.published_at,
            source_name = excluded.source_name,
            tier = NULL,
            summary = NULL
        """, (art_id, run_id, url, title, published_at, summary, tier, source_name, created_at))
        conn.commit()


def get_run_articles(run_id: str) -> list[dict]:
    """查某次运行的所有文章"""
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT id, title, url, published_at, summary, tier, source_name FROM articles WHERE run_id = ? ORDER BY created_at ASC", (run_id,))
        rows = cursor.fetchall()
        return [dict(row) for row in rows]


def get_all_runs() -> list[dict]:
    """查所有运行记录（按时间倒序），保证返回 run_id 字段"""
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM runs ORDER BY created_at DESC")
        rows = cursor.fetchall()
        result = []
        for row in rows:
            d = dict(row)
            d["run_id"] = d.get("id", "")
            result.append(d)
        return result


def is_duplicate(url: str) -> bool:
    """检查 url 是否在 dedup 表"""
    url_hash = get_md5(url)
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT 1 FROM dedup WHERE url_hash = ? OR url = ? LIMIT 1", (url_hash, url))
        return cursor.fetchone() is not None


def add_to_dedup(url: str, title: str, tier: str = None):
    """加入去重库（使用 INSERT OR IGNORE 确保原子去重），包含 tier
    T1 可升级已存在的 T2 记录（T1 优先级高于 T2）
    已存在的记录会刷新 added_at 为本次运行时间，使去重库按最近运行排序"""
    url_hash = get_md5(url)
    added_at = datetime.now(timezone.utc).isoformat()
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("""
        INSERT OR IGNORE INTO dedup (url_hash, url, title, added_at, tier)
        VALUES (?, ?, ?, ?, ?)
        """, (url_hash, url, title, added_at, tier))
        # 已存在记录刷新 added_at + title（保持 tier 升级逻辑不变）
        cursor.execute(
            "UPDATE dedup SET added_at = ?, title = ? WHERE url_hash = ? OR url = ?",
            (added_at, title, url_hash, url)
        )
        # T1 可以覆盖已有的 T2；T2 不覆盖 T1；任意 tier 覆盖 NULL/空串
        if tier:
            cursor.execute(
                "UPDATE dedup SET tier = ? WHERE (url_hash = ? OR url = ?) AND (tier IS NULL OR tier = '' OR (tier = 'T2' AND ? = 'T1'))",
                (tier, url_hash, url, tier)
            )
        conn.commit()


def clear_dedup() -> int:
    """清空 dedup 表所有记录，返回清空的条数"""
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT COUNT(*) as count FROM dedup")
        row = cursor.fetchone()
        count = row["count"] if row else 0
        cursor.execute("DELETE FROM dedup")
        conn.commit()
        return count


def remove_from_dedup(url: str) -> bool:
    """从去重库移除单条记录，返回是否确实删除了一行（不存在返回 False）"""
    url_hash = get_md5(url)
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("DELETE FROM dedup WHERE url_hash = ? OR url = ?", (url_hash, url))
        conn.commit()
        return cursor.rowcount > 0


def get_dedup_list() -> list[dict]:
    """读取去重库全部内容，包含 url, title, added_at, tier 字段"""
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT url, title, added_at, tier FROM dedup ORDER BY added_at DESC")
        rows = cursor.fetchall()
        return [dict(row) for row in rows]


def update_article(article_id: str, **kwargs):
    """更新文章任意字段（如 tier / summary）"""
    if not kwargs:
        return
    fields = []
    values = []
    for k, v in kwargs.items():
        fields.append(f"{k} = ?")
        values.append(v)
    values.append(article_id)
    query = f"UPDATE articles SET {', '.join(fields)} WHERE id = ?"
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute(query, values)
        conn.commit()


def get_run_filtered_articles(run_id: str) -> list[dict]:
    """返回某次运行筛选后的文章列表（tier 不为 null）"""
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute(
            """
            SELECT id, title, url, published_at, summary, tier, source_name
            FROM articles
            WHERE run_id = ? AND tier IS NOT NULL AND tier != ''
            ORDER BY created_at ASC
            """,
            (run_id,)
        )
        rows = cursor.fetchall()
        return [dict(row) for row in rows]


def get_stats() -> dict:
    """获取聚合运行统计指标"""
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM runs")
        all_runs = [dict(r) for r in cursor.fetchall()]

        total_runs = len(all_runs)
        total_pushed = sum((r.get("filtered_count") or 0) for r in all_runs)
        extra_tokens = int(get_setting("extra_tokens_used", "0") or "0")
        total_tokens = sum((r.get("token_used") or 0) for r in all_runs) + extra_tokens

        done_count = len([r for r in all_runs if r.get("status") == "done"])
        success_rate = round(done_count / total_runs * 100) if total_runs > 0 else 0

        cursor.execute("SELECT * FROM runs ORDER BY created_at DESC LIMIT 1")
        last_run = cursor.fetchone()

        if last_run:
            last_run_dict = dict(last_run)
            return {
                "total_runs": total_runs,
                "total_articles_pushed": total_pushed,
                "total_tokens_used": total_tokens,
                "success_rate": success_rate,
                "last_run_at": last_run_dict.get("created_at", ""),
                "last_run_status": last_run_dict.get("status", "ready"),
                "last_run_t1": last_run_dict.get("t1_count", 0),
                "last_run_t2": last_run_dict.get("t2_count", 0),
            }
        else:
            return {
                "total_runs": 0,
                "total_articles_pushed": 0,
                "total_tokens_used": total_tokens,
                "success_rate": 0,
                "last_run_at": "",
                "last_run_status": "ready",
                "last_run_t1": 0,
                "last_run_t2": 0,
            }


def get_setting(key: str, default: str = "") -> str:
    """获取 settings 表中的配置项"""
    try:
        with get_db() as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT value FROM settings WHERE key = ?", (key,))
            row = cursor.fetchone()
            return row["value"] if row else default
    except Exception:
        return default


def set_setting(key: str, value: str) -> None:
    """写入或更新 settings 表配置项"""
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("""
        INSERT INTO settings (key, value) VALUES (?, ?)
        ON CONFLICT(key) DO UPDATE SET value = excluded.value
        """, (key, str(value)))
        conn.commit()


def increment_total_tokens(amount: int) -> None:
    """将 token 消耗追加记录"""
    if not amount or amount <= 0:
        return
    current = int(get_setting("extra_tokens_used", "0") or "0")
    set_setting("extra_tokens_used", str(current + amount))


# ══════════════════════════════════════════════════════════
#  用户认证 & 激活码 相关函数
# ══════════════════════════════════════════════════════════

def hash_password(pwd: str) -> str:
    """使用加盐 PBKDF2-SHA256 对密码进行哈希"""
    salt = secrets.token_hex(16)
    dk = hashlib.pbkdf2_hmac("sha256", pwd.encode("utf-8"), salt.encode("utf-8"), 200_000)
    return f"pbkdf2_sha256${salt}${dk.hex()}"


def verify_password(pwd: str, stored_hash: str) -> tuple[bool, bool]:
    """校验密码，返回 (是否匹配, 是否需要升级为加盐 PBKDF2 哈希)"""
    if not stored_hash:
        return False, False
    if stored_hash.startswith("pbkdf2_sha256$"):
        parts = stored_hash.split("$", 2)
        if len(parts) != 3:
            return False, False
        _, salt, expected_hex = parts
        dk = hashlib.pbkdf2_hmac("sha256", pwd.encode("utf-8"), salt.encode("utf-8"), 200_000)
        return hmac.compare_digest(dk.hex(), expected_hex), False
    # 兼容旧版无盐 SHA-256 哈希，匹配后提示调用方自动升级
    legacy = hashlib.sha256(pwd.encode("utf-8")).hexdigest()
    return hmac.compare_digest(legacy, stored_hash), True


def update_user_password_hash(username: str, new_hash: str) -> None:
    """更新用户密码哈希（用于旧密码无缝升级）"""
    with get_db() as conn:
        conn.execute(
            "UPDATE users SET password_hash = ? WHERE username = ?",
            (new_hash, username),
        )
        conn.commit()


def create_user(username: str, password_hash: str) -> None:
    """创建新用户"""
    created_at = datetime.now(timezone.utc).isoformat()
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("""
        INSERT INTO users (username, password_hash, created_at)
        VALUES (?, ?, ?)
        """, (username, password_hash, created_at))
        conn.commit()


def get_user(username: str) -> dict | None:
    """按昵称查询用户，返回 dict 或 None"""
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM users WHERE username = ?", (username,))
        row = cursor.fetchone()
        return dict(row) if row else None


def create_activation_code(code: str) -> None:
    """插入一条新的激活码"""
    created_at = datetime.now(timezone.utc).isoformat()
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("""
        INSERT INTO activation_codes (code, is_used, created_at)
        VALUES (?, 0, ?)
        """, (code, created_at))
        conn.commit()


def verify_and_use_code(code: str, username: str) -> bool:
    """原子验证并使用激活码：直接 UPDATE 看 affected rows，消除并发竞态。返回 True 表示成功。"""
    used_at = datetime.now(timezone.utc).isoformat()
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute(
            "UPDATE activation_codes SET is_used = 1, used_by = ?, used_at = ? WHERE code = ? AND is_used = 0",
            (username, used_at, code)
        )
        conn.commit()
        return cursor.rowcount > 0


def get_all_codes() -> list[dict]:
    """获取所有激活码及其状态（管理员用）"""
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("""
        SELECT code, is_used, used_by, used_at, created_at, note
        FROM activation_codes
        ORDER BY created_at DESC
        """)
        rows = cursor.fetchall()
        return [dict(row) for row in rows]


def update_code_note(code: str, note: str) -> bool:
    """更新激活码的备注。返回 True 表示成功。"""
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute(
            "UPDATE activation_codes SET note = ? WHERE code = ?",
            (note, code)
        )
        conn.commit()
        return cursor.rowcount > 0
