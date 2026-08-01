import sqlite3
import hashlib
from datetime import datetime, timezone
import os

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
            filtered_count INTEGER,
            t1_count INTEGER,
            t2_count INTEGER,
            token_used INTEGER,
            status TEXT
        )
        """)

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
            added_at TEXT
        )
        """)

        cursor.execute("""
        CREATE TABLE IF NOT EXISTS settings (
            key TEXT PRIMARY KEY,
            value TEXT
        )
        """)
        conn.commit()


def get_md5(text: str) -> str:
    """计算字符串 MD5 哈希"""
    return hashlib.md5(text.encode("utf-8")).hexdigest()


def create_run(run_id: str, source_count: int):
    """创建一条运行记录，status=running"""
    created_at = datetime.now(timezone.utc).isoformat()
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("""
        INSERT INTO runs (id, created_at, source_count, fetched_count, filtered_count, t1_count, t2_count, token_used, status)
        VALUES (?, ?, ?, 0, 0, 0, 0, 0, 'running')
        """, (run_id, created_at, source_count))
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
    """获取单条运行记录"""
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM runs WHERE id = ?", (run_id,))
        row = cursor.fetchone()
        return dict(row) if row else None


def insert_article(article_dict: dict):
    """插入文章，url_hash 重复则跳过"""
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
            source_name = excluded.source_name
        """, (art_id, run_id, url, title, published_at, summary, tier, source_name, created_at))
        conn.commit()


def get_run_articles(run_id: str) -> list[dict]:
    """查某次运行的所有文章"""
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM articles WHERE run_id = ? ORDER BY created_at ASC", (run_id,))
        rows = cursor.fetchall()
        return [dict(row) for row in rows]


def get_all_runs() -> list[dict]:
    """查所有运行记录（按时间倒序）"""
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM runs ORDER BY created_at DESC")
        rows = cursor.fetchall()
        return [dict(row) for row in rows]


def is_duplicate(url: str) -> bool:
    """检查 url 是否在 dedup 表"""
    url_hash = get_md5(url)
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT 1 FROM dedup WHERE url_hash = ? OR url = ? LIMIT 1", (url_hash, url))
        return cursor.fetchone() is not None


def add_to_dedup(url: str, title: str):
    """加入去重库"""
    url_hash = get_md5(url)
    added_at = datetime.now(timezone.utc).isoformat()
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("""
        INSERT OR IGNORE INTO dedup (url_hash, url, title, added_at)
        VALUES (?, ?, ?, ?)
        """, (url_hash, url, title, added_at))
        conn.commit()


def get_dedup_list() -> list[dict]:
    """读取去重库全部内容"""
    with get_db() as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM dedup ORDER BY added_at DESC")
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
            SELECT title, url, published_at, summary, tier, source_name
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
        cursor.execute(
            "SELECT COUNT(*) as total_runs, SUM(filtered_count) as total_pushed, SUM(token_used) as total_tokens FROM runs"
        )
        row = cursor.fetchone()

        total_runs = row["total_runs"] or 0
        total_pushed = row["total_pushed"] or 0
        total_tokens = row["total_tokens"] or 0

        cursor.execute("SELECT * FROM runs ORDER BY created_at DESC LIMIT 1")
        last_run = cursor.fetchone()

        if last_run:
            last_run_dict = dict(last_run)
            return {
                "total_runs": total_runs,
                "total_articles_pushed": total_pushed,
                "total_tokens_used": total_tokens,
                "last_run_at": last_run_dict.get("created_at", ""),
                "last_run_status": last_run_dict.get("status", "ready"),
                "last_run_t1": last_run_dict.get("t1_count", 0),
                "last_run_t2": last_run_dict.get("t2_count", 0),
            }
        else:
            return {
                "total_runs": 0,
                "total_articles_pushed": 0,
                "total_tokens_used": 0,
                "last_run_at": "",
                "last_run_status": "ready",
                "last_run_t1": 0,
                "last_run_t2": 0,
            }


