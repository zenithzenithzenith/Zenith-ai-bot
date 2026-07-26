"""
db/database.py — SQLAlchemy 引擎与会话工厂

连接字符串优先级：
  1. 环境变量 DATABASE_URL
  2. 默认 sqlite:///ai_news_bot.db（项目根目录）

本模块使用同步 SQLAlchemy Session，与现有同步工作流代码兼容。
"""

import os
import logging
from contextlib import contextmanager

from sqlalchemy import create_engine, event
from sqlalchemy.orm import sessionmaker, scoped_session

# 计算默认 SQLite 路径：项目根目录下的 ai_news_bot.db
_BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_DEFAULT_DB_PATH = os.path.join(_BASE_DIR, "ai_news_bot.db")
_DEFAULT_URL = f"sqlite:///{_DEFAULT_DB_PATH}"

DATABASE_URL = os.getenv("DATABASE_URL", _DEFAULT_URL)

# 引擎配置
_engine_kwargs = {}

if DATABASE_URL.startswith("sqlite"):
    # SQLite 专用优化：启用 WAL 模式、外键约束、30s 忙等待
    _engine_kwargs.update({
        "connect_args": {"check_same_thread": False, "timeout": 30},
        "pool_pre_ping": True,
    })
else:
    # PostgreSQL / 其他关系型数据库连接池配置
    _engine_kwargs.update({
        "pool_size": 5,
        "max_overflow": 10,
        "pool_pre_ping": True,
        "pool_recycle": 1800,
    })

engine = create_engine(DATABASE_URL, echo=False, **_engine_kwargs)

# SQLite WAL 模式与外键约束（每次连接时执行 PRAGMA）
if DATABASE_URL.startswith("sqlite"):
    @event.listens_for(engine, "connect")
    def _set_sqlite_pragma(dbapi_conn, connection_record):
        cursor = dbapi_conn.cursor()
        cursor.execute("PRAGMA journal_mode=WAL")
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.close()

# 会话工厂
_session_factory = sessionmaker(bind=engine, autocommit=False, autoflush=False)
SessionLocal = scoped_session(_session_factory)


def init_db():
    """创建所有 ORM 模型对应的数据库表（如已存在则跳过）。
    应在 FastAPI lifespan 启动阶段调用。
    """
    from db.models import Base  # 延迟导入，避免循环依赖
    Base.metadata.create_all(bind=engine)
    _ensure_article_columns()  # UPGRADE-04: 给已存在的 articles 表补齐 embedding 列
    _ensure_run_record_columns()  # 给已存在的 run_records 表补齐 token 相关列
    logging.info(f"数据库初始化完成 — {DATABASE_URL}")


def _ensure_article_columns():
    """UPGRADE-04: 为已存在的 articles 表幂等补齐 embedding / embedding_model 列。

    SQLAlchemy create_all 只创建缺失的表，不会给已存在的表添加新列。
    本函数通过 inspector 检查并 ALTER TABLE ADD COLUMN。
    仅 SQLite 适配（项目默认）；其他后端请通过 alembic 迁移。
    """
    if not DATABASE_URL.startswith("sqlite"):
        return
    try:
        from sqlalchemy import inspect, text
        insp = inspect(engine)
        if "articles" not in insp.get_table_names():
            return
        existing = {c["name"] for c in insp.get_columns("articles")}
        with engine.begin() as conn:
            if "embedding" not in existing:
                conn.execute(text("ALTER TABLE articles ADD COLUMN embedding BLOB"))
                logging.info("数据库迁移：articles.embedding 列已添加")
            if "embedding_model" not in existing:
                conn.execute(text("ALTER TABLE articles ADD COLUMN embedding_model VARCHAR(128)"))
                logging.info("数据库迁移：articles.embedding_model 列已添加")
    except Exception as e:
        logging.warning(f"articles 表 embedding 列迁移检查失败（可忽略，语义去重将降级）: {e}")


def _ensure_run_record_columns():
    """为已存在的 run_records 表幂等补齐 llm_model / total_tokens / token_usage 列。

    SQLAlchemy create_all 只创建缺失的表，不会给已存在的表添加新列。
    本函数通过 inspector 检查并 ALTER TABLE ADD COLUMN。
    仅 SQLite 适配（项目默认）；其他后端请通过 alembic 迁移。
    """
    if not DATABASE_URL.startswith("sqlite"):
        return
    try:
        from sqlalchemy import inspect, text
        insp = inspect(engine)
        if "run_records" not in insp.get_table_names():
            return
        existing = {c["name"] for c in insp.get_columns("run_records")}
        with engine.begin() as conn:
            if "llm_model" not in existing:
                conn.execute(text("ALTER TABLE run_records ADD COLUMN llm_model VARCHAR(128) DEFAULT ''"))
                logging.info("数据库迁移：run_records.llm_model 列已添加")
            if "total_tokens" not in existing:
                conn.execute(text("ALTER TABLE run_records ADD COLUMN total_tokens INTEGER DEFAULT 0"))
                logging.info("数据库迁移：run_records.total_tokens 列已添加")
            if "token_usage" not in existing:
                conn.execute(text("ALTER TABLE run_records ADD COLUMN token_usage JSON"))
                logging.info("数据库迁移：run_records.token_usage 列已添加")
    except Exception as e:
        logging.warning(f"run_records 表 token 列迁移检查失败: {e}")


@contextmanager
def get_db():
    """上下文管理器：自动获取/提交/回滚/关闭 Session。

    用法：
        with get_db() as db:
            db.query(Article).all()
    """
    session = SessionLocal()
    try:
        yield session
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()
        SessionLocal.remove()
