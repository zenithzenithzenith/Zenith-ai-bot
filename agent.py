import os
os.environ["OTEL_SDK_DISABLED"] = "true"
os.environ["OTEL_PYTHON_DISABLED"] = "true"
os.environ["OTEL_TRACES_EXPORTER"] = "none"

from contextlib import asynccontextmanager
from contextvars import ContextVar
import asyncio
import copy
import hmac
import hashlib
import json
import logging
import logging.handlers
from core.config import get_settings, reload_settings, save_env_updates
from core.llm_client import call_llm_with_backoff, LLMNetworkError
from pydantic import ValidationError
import os

_current_run_id: ContextVar[str] = ContextVar("run_id", default="")

import threading
_run_token_usage_lock = threading.Lock()
_run_token_usage = {}  # run_id -> {"stage1": {...}, "stage2": {...}}

def record_token_usage(stage: str, prompt_tokens: int, completion_tokens: int, total_tokens: int) -> None:
    run_id = _current_run_id.get("")
    if not run_id:
        return
    with _run_token_usage_lock:
        if run_id not in _run_token_usage:
            _run_token_usage[run_id] = {
                "stage1": {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0},
                "stage2": {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0}
            }
        normalized_stage = "stage2" if stage == "stage2" else "stage1"
        st_usage = _run_token_usage[run_id][normalized_stage]
        st_usage["prompt_tokens"] += prompt_tokens
        st_usage["completion_tokens"] += completion_tokens
        st_usage["total_tokens"] += total_tokens

class RunIdFilter(logging.Filter):
    def filter(self, record):
        record.run_id = _current_run_id.get("-")
        # Extract trace_id from current OpenTelemetry context
        span_context = trace.get_current_span().get_span_context()
        if span_context and span_context.is_valid:
            record.trace_id = format(span_context.trace_id, "032x")
        else:
            record.trace_id = "-"
        return True

_run_id_filter = RunIdFilter()
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import re
import difflib
from pathlib import Path

import pytz
import uvicorn
# PROD-5: python-json-logger 结构化 JSON 日志
from pythonjsonlogger import json as json_log_formatter
from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.jobstores.sqlalchemy import SQLAlchemyJobStore
from apscheduler.executors.pool import ThreadPoolExecutor
from fastapi import BackgroundTasks, Depends, FastAPI, Header, HTTPException, Request, UploadFile, File, Form
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, JSONResponse
from filelock import FileLock, Timeout

# PROD-4: API 速率限制
from slowapi import Limiter, _rate_limit_exceeded_handler
from slowapi.util import get_remote_address
from slowapi.errors import RateLimitExceeded
from slowapi.middleware import SlowAPIMiddleware

from prometheus_fastapi_instrumentator import Instrumentator
from core.metrics import active_runs, articles_processed
from core.tracing import tracer
from opentelemetry import trace

from ai_news_bot import (
    AIService,
    DeduplicationService,
    NotificationService,
    ReturnOnlyChannel,
    ScraperService,
)

from core.news_agent import build_news_agent
# UPGRADE-04: 语义去重（基于标题向量相似度，避免同事件多次推送）
from core.semantic_dedup import is_semantically_duplicate, add_articles_to_index, reset_semantic_session, semantic_dedup_health
from core.config import get_settings
from channels.base import ChannelMessage
from channels.registry import ChannelRegistry, initialize_channels, load_channels_config, save_channels_config


class ConfigServiceMeta(type):
    @property
    def MAX_ARTICLE_AGE_HOURS(cls):
        return get_settings().max_article_age_hours
    @MAX_ARTICLE_AGE_HOURS.setter
    def MAX_ARTICLE_AGE_HOURS(cls, val):
        get_settings().max_article_age_hours = val

    @property
    def MAX_ARTICLES_PER_SOURCE(cls):
        return get_settings().max_articles_per_source
    @MAX_ARTICLES_PER_SOURCE.setter
    def MAX_ARTICLES_PER_SOURCE(cls, val):
        get_settings().max_articles_per_source = val

    @property
    def WX_APP_TOKEN(cls):
        return get_settings().wx_app_token
    @WX_APP_TOKEN.setter
    def WX_APP_TOKEN(cls, val):
        get_settings().wx_app_token = val

    @property
    def WX_UID(cls):
        return get_settings().wx_uid
    @WX_UID.setter
    def WX_UID(cls, val):
        get_settings().wx_uid = val

    @property
    def XIAOMI_API_KEY(cls):
        return get_settings().xiaomi_api_key
    @XIAOMI_API_KEY.setter
    def XIAOMI_API_KEY(cls, val):
        get_settings().xiaomi_api_key = val

    @property
    def XIAOMI_API_BASE(cls):
        return get_settings().xiaomi_api_base

    @property
    def XIAOMI_MODEL(cls):
        return get_settings().xiaomi_model

    @property
    def LLM_PROVIDER(cls):
        return get_settings().llm_provider
    @LLM_PROVIDER.setter
    def LLM_PROVIDER(cls, val):
        get_settings().llm_provider = val

    @property
    def OLLAMA_MODEL(cls):
        return get_settings().ollama_model
    @OLLAMA_MODEL.setter
    def OLLAMA_MODEL(cls, val):
        get_settings().ollama_model = val

    @property
    def FEEDS(cls):
        return get_settings().feeds

    @property
    def T1_MIN(cls):
        return get_settings().t1_min
    @property
    def T1_MAX(cls):
        return get_settings().t1_max
    @property
    def T2_MIN(cls):
        return get_settings().t2_min
    @property
    def T2_MAX(cls):
        return get_settings().t2_max

class ConfigService(metaclass=ConfigServiceMeta):
    def __init__(self, *args, **kwargs):
        pass
from db import init_db, get_db, RunRecord, RunStatusEnum, DbLock
from sqlalchemy import func



# AIService initialization and helper methods are natively implemented in ai_news_bot.py

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
# RUN_HISTORY_FILE 已废弃，运行历史存入 run_records 表
LOCK_FILE = os.path.join(BASE_DIR, "ai_news_bot.lock")
FEEDS_FILE = os.path.join(BASE_DIR, "feeds.json")
# Deprecated: scheduling is now configured by scheduler_config.json and /config/scheduler.
# SCHEDULE_CRON and SCHEDULE_ENABLED are kept only for backward compatibility and are not used by SchedulerService.
SCHEDULE_CRON = os.getenv("SCHEDULE_CRON", "0 8,20 * * *")
SCHEDULE_ENABLED = os.getenv("SCHEDULE_ENABLED", "true").lower() == "true"
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "")
AGENT_API_TOKEN = os.getenv("AGENT_API_TOKEN", "")

from core.task_fsm import TaskState, TaskContext, TaskFSMRegistry

registry = TaskFSMRegistry()

@asynccontextmanager
async def lifespan(app: FastAPI):
    setup_logging()
    initialize_channels()
    
    # GAP-01: 初始化数据库表（create_all，已存在则跳过）
    init_db()
    recover_running_tasks()
    if not scheduler.running:
        scheduler.start()
        logging.info("APScheduler started")
    configure_scheduler()
    yield
    if scheduler.running:
        scheduler.shutdown(wait=False)
        logging.info("APScheduler shutdown")

app = FastAPI(
    title="AI News Bot Agent API",
    description="AI news workflow agent with trigger, status, and history APIs.",
    version="1.1.0",
    lifespan=lifespan,
)

# Register Prometheus Instrumentator
Instrumentator().instrument(app).expose(app, endpoint="/metrics")

# CORS: 收窄跨域白名单，防止 CSRF；局域网部署在 .env 中配置 CORS_ORIGINS
_cors_raw = os.getenv("CORS_ORIGINS", "http://localhost:8765,http://127.0.0.1:8765")
CORS_ALLOWED_ORIGINS = [o.strip() for o in _cors_raw.split(",") if o.strip()]
# 允许 file:// 直接打开 dashboard.html（浏览器将 Origin 设为 "null"）
if "null" not in CORS_ALLOWED_ORIGINS:
    CORS_ALLOWED_ORIGINS.append("null")

app.add_middleware(
    CORSMiddleware,
    allow_origins=CORS_ALLOWED_ORIGINS,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# PROD-4: 配置 slowapi 速率限制器
limiter = Limiter(key_func=get_remote_address, default_limits=[])
app.state.limiter = limiter
app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)
app.add_middleware(SlowAPIMiddleware)


# ---- 管理接口 Token 鉴权 ----
async def verify_agent_token(
    x_agent_token: str = Header(default="", alias="X-Agent-Token")
):
    """校验管理接口 Token，AGENT_API_TOKEN 未设置时跳过校验（兼容本地开发）"""
    if AGENT_API_TOKEN and not hmac.compare_digest(x_agent_token, AGENT_API_TOKEN):
        raise HTTPException(status_code=401, detail="Unauthorized: invalid X-Agent-Token")

def _sanitize_env_value(value: str) -> str:
    """过滤 .env 写入值中的控制字符，防止换行注入攻击"""
    return str(value).replace('\n', '').replace('\r', '').replace('\x00', '')


# ---- 补充 ConfigService 缺失的配置读写管理方法 ----
def get_filter_config():
    from core.config import load_filter_preferences_from_file
    settings = get_settings()
    file_prefs = load_filter_preferences_from_file()
    if file_prefs:
        settings.filter_preferences = file_prefs
    return {
        "interest_focus": settings.interest_focus,
        "exclude_topics": settings.exclude_topics,
        "custom_t1_rule": settings.custom_t1_rule,
        "custom_t2_rule": settings.custom_t2_rule,
        "max_article_age_hours": settings.max_article_age_hours,
        "allow_no_time_articles": settings.allow_no_time_articles,
        "max_articles_per_source": settings.max_articles_per_source,
        "filter_preferences": settings.filter_preferences,
    }


def update_filter_config(body: dict, operator: str = "admin"):
    settings = get_settings()
    current_data = settings.model_dump()
    
    field_map = {
        "interest_focus": "interest_focus",
        "exclude_topics": "exclude_topics",
        "custom_t1_rule": "custom_t1_rule",
        "custom_t2_rule": "custom_t2_rule",
        "max_article_age_hours": "max_article_age_hours",
        "allow_no_time_articles": "allow_no_time_articles",
        "max_articles_per_source": "max_articles_per_source",
        "filter_preferences": "filter_preferences",
        "preferences": "filter_preferences",
    }
    
    for body_key, field_name in field_map.items():
        if body_key in body:
            val = body[body_key]
            if field_name in ("interest_focus", "exclude_topics", "custom_t1_rule", "custom_t2_rule", "filter_preferences"):
                if isinstance(val, list):
                    current_data[field_name] = "\n".join(str(p).strip() for p in val if str(p).strip())
                else:
                    current_data[field_name] = str(val).strip()
            elif field_name == "max_article_age_hours":
                current_data[field_name] = int(val)
            elif field_name == "max_articles_per_source":
                current_data[field_name] = int(val)
            elif field_name == "allow_no_time_articles":
                current_data[field_name] = bool(val)

    # 写入 filter_config.json 保持持久化
    if "filter_preferences" in body or "preferences" in body:
        pref_val = body.get("filter_preferences") or body.get("preferences") or ""
        if isinstance(pref_val, list):
            pref_str = "\n".join(str(p).strip() for p in pref_val if str(p).strip())
        else:
            pref_str = str(pref_val).strip()
        cfg_path = os.path.join(BASE_DIR, "filter_config.json")
        cfg_json = {}
        if os.path.exists(cfg_path):
            try:
                with open(cfg_path, "r", encoding="utf-8") as f:
                    cfg_json = json.load(f)
            except Exception:
                pass
        cfg_json["filter_preferences"] = pref_str
        try:
            with open(cfg_path, "w", encoding="utf-8") as f:
                json.dump(cfg_json, f, ensure_ascii=False, indent=2)
        except Exception as ex:
            logging.warning(f"Failed to write filter_config.json: {ex}")

    # 1. Schema 校验
    from core.config import AppSettings
    try:
        AppSettings(**current_data)
    except ValidationError as e:
        raise HTTPException(status_code=422, detail=str(e))
        
    # 2. 识别变化，写入 env 与 DB
    db_updates = []
    env_updates = {}
    
    for body_key, field_name in field_map.items():
        if body_key in body:
            new_val = current_data[field_name]
            old_val = getattr(settings, field_name, "")
            if new_val != old_val:
                env_key = field_name.upper()
                env_updates[env_key] = str(new_val)
                db_updates.append((env_key, str(old_val), str(new_val)))

    if db_updates:
        save_env_updates(env_updates)
        for k, v in env_updates.items():
            os.environ[k] = v
        reload_settings()
        
        with get_db() as db:
            from db import ConfigAuditLog
            for key, old, new in db_updates:
                audit = ConfigAuditLog(
                    operator=operator,
                    config_key=key,
                    old_value=old,
                    new_value=new
                )
                db.add(audit)

    from core.config import reload_settings; reload_settings()


def get_credentials_config():
    settings = get_settings()
    return {
        "wx_app_token": settings.wx_app_token,
        "wx_uid": settings.wx_uid,
        "xiaomi_api_key": settings.xiaomi_api_key,
        "tencent_secret_id": settings.tencent_secret_id,
        "tencent_secret_key": settings.tencent_secret_key,
    }


def update_credentials_config(body: dict, operator: str = "admin"):
    settings = get_settings()
    current_data = settings.model_dump()
    
    field_map = {
        "wx_app_token": "wx_app_token",
        "wx_uid": "wx_uid",
        "xiaomi_api_key": "xiaomi_api_key",
        "tencent_secret_id": "tencent_secret_id",
        "tencent_secret_key": "tencent_secret_key",
    }
    
    for body_key, field_name in field_map.items():
        if body_key in body:
            current_data[field_name] = str(body[body_key]).strip()
            
    # 1. Schema 校验
    from core.config import AppSettings
    try:
        AppSettings(**current_data)
    except ValidationError as e:
        raise HTTPException(status_code=422, detail=str(e))
        
    # 2. 识别变化，写入 env 与 DB
    db_updates = []
    env_updates = {}
    
    for body_key, field_name in field_map.items():
        if body_key in body:
            new_val = current_data[field_name]
            old_val = getattr(settings, field_name)
            if new_val != old_val:
                env_key = field_name.upper()
                env_updates[env_key] = str(new_val)
                db_updates.append((env_key, str(old_val), str(new_val)))
                
    if db_updates:
        save_env_updates(env_updates)
        for k, v in env_updates.items():
            os.environ[k] = v
        reload_settings()
        
        with get_db() as db:
            from db import ConfigAuditLog
            for key, old, new in db_updates:
                audit = ConfigAuditLog(
                    operator=operator,
                    config_key=key,
                    old_value=old,
                    new_value=new
                )
                db.add(audit)
DASHBOARD_FILE = os.path.join(BASE_DIR, "dashboard.html")
_job_db_path = os.path.join(BASE_DIR, "jobs.db")
scheduler = BackgroundScheduler(
    jobstores={"default": SQLAlchemyJobStore(url=f"sqlite:///{_job_db_path}")},
    executors={"default": ThreadPoolExecutor(4)},
    timezone="Asia/Shanghai"
)


def setup_logging() -> None:
    log_dir = os.path.join(BASE_DIR, "logs")
    os.makedirs(log_dir, exist_ok=True)
    log_file_path = os.path.join(log_dir, "agent.log")
    log_level_str = os.getenv("LOG_LEVEL", "INFO").upper()
    log_level = getattr(logging, log_level_str, logging.INFO)

    root_logger = logging.getLogger()
    root_logger.setLevel(log_level)

    if not root_logger.handlers:
        stream_handler = logging.StreamHandler()
        stream_handler.setFormatter(logging.Formatter(
            "%(asctime)s - %(levelname)s - [%(filename)s:%(lineno)d] - [run_id=%(run_id)s trace_id=%(trace_id)s] - %(message)s"
        ))
        root_logger.addHandler(stream_handler)

    if not any(
        isinstance(handler, logging.handlers.RotatingFileHandler)
        and getattr(handler, "baseFilename", "") == log_file_path
        for handler in root_logger.handlers
    ):
        file_handler = logging.handlers.RotatingFileHandler(
            log_file_path,
            maxBytes=5 * 1024 * 1024,
            backupCount=5,
            encoding="utf-8",
        )
        # PROD-5: 文件日志使用结构化 JSON 格式，控制台保持可读格式
        json_formatter = json_log_formatter.JsonFormatter(
            fmt="%(asctime)s %(levelname)s %(filename)s %(lineno)d %(run_id)s %(trace_id)s %(message)s",
            rename_fields={
                "asctime": "timestamp",
                "levelname": "level",
                "filename": "source",
                "lineno": "line",
                "message": "msg",
            },
        )
        file_handler.setFormatter(json_formatter)
        root_logger.addHandler(file_handler)

    for handler in root_logger.handlers:
        if not any(isinstance(f, RunIdFilter) for f in handler.filters):
            handler.addFilter(RunIdFilter())


def _now_run_id() -> str:
    return datetime.now(pytz.timezone("Asia/Shanghai")).replace(microsecond=0).isoformat()


def _compact_articles(articles: list) -> list:
    return [
        {
            "title": article.get("title", ""),
            "url": article.get("link", article.get("url", "")),
            "tier": article.get("tier", ""),
            "source": article.get("source", ""),
        }
        for article in articles
    ]


def _trim_run_history_db() -> None:
    """PROD-3: 自动清理超过 ARCHIVE_DAYS 天的旧运行记录，防止数据库无限增长。"""
    archive_days = int(os.getenv("RUN_HISTORY_ARCHIVE_DAYS", "30"))
    max_entries = int(os.getenv("RUN_HISTORY_MAX_ENTRIES", "200"))

    try:
        with get_db() as db:
            # 策略1：按时间裁剪
            if archive_days > 0:
                cutoff = datetime.now(pytz.utc) - timedelta(days=archive_days)
                deleted = db.query(RunRecord).filter(
                    RunRecord.started_at < cutoff
                ).delete(synchronize_session=False)
                if deleted:
                    logging.info(f"[PROD-3] run_records 按时间裁剪：移除 {deleted} 条超过 {archive_days} 天的旧记录")

            # 策略2：按条目数截断（保留最新的 max_entries 条）
            total = db.query(RunRecord).count()
            if total > max_entries:
                # 找到第 max_entries 新的记录的 started_at 作为截止线
                cutoff_row = db.query(RunRecord.started_at).order_by(
                    RunRecord.started_at.desc()
                ).offset(max_entries).first()
                if cutoff_row:
                    deleted = db.query(RunRecord).filter(
                        RunRecord.started_at <= cutoff_row[0]
                    ).delete(synchronize_session=False)
                    if deleted:
                        logging.info(f"[PROD-3] run_records 按条目数截断：移除 {deleted} 条旧记录，保留最新 {max_entries} 条")
    except Exception as e:
        logging.error(f"[PROD-3] run_records 自动清理失败: {e}")


class DbLockManager:
    @staticmethod
    def acquire(name: str, ttl_seconds: int = 3600) -> bool:
        """尝试获取一个数据库锁，返回是否成功。"""
        now = datetime.now(timezone.utc)
        try:
            with get_db() as db:
                # 1. 删除已过期的锁记录
                db.query(DbLock).filter(
                    DbLock.name == name,
                    DbLock.expires_at < now
                ).delete(synchronize_session=False)
                db.commit()

                # 2. 尝试插入新的锁记录
                expires_at = now + timedelta(seconds=ttl_seconds)
                lock = DbLock(
                    name=name,
                    acquired_at=now,
                    expires_at=expires_at
                )
                db.add(lock)
                db.commit()
                logging.info(f"Successfully acquired DB lock: {name}")
                return True
        except Exception as e:
            # 任何异常（例如主键冲突）均代表锁已被占用
            logging.warning(f"Failed to acquire DB lock {name} (it might be locked by another instance): {e}")
            return False

    @staticmethod
    def release(name: str) -> None:
        """释放锁"""
        try:
            with get_db() as db:
                db.query(DbLock).filter(DbLock.name == name).delete(synchronize_session=False)
                db.commit()
                logging.info(f"Released DB lock: {name}")
        except Exception as e:
            logging.error(f"Failed to release DB lock {name}: {e}")


def sync_task_to_db(context: TaskContext):
    """Sync the in-memory TaskContext state and progress to RunRecord DB."""
    try:
        with get_db() as db:
            existing = db.query(RunRecord).filter(RunRecord.run_id == context.run_id).first()
            
            # Map FSM TaskState value to RunStatusEnum/string
            status_val = context.state.value
            
            # Build extra json containing stage, progress, message, result, error, state, etc.
            extra_data = {
                "state": context.state.value,
                "stage": context.stage,
                "progress": context.progress,
                "message": context.message,
            }
            if context.result:
                # Merge context.result fields
                for k, v in context.result.items():
                    if k not in ("run_id", "status", "started_at", "finished_at"):
                        extra_data[k] = v
                
            extra_json_str = json.dumps(extra_data, ensure_ascii=False)
            
            started_at_utc = context.started_at
            if started_at_utc and started_at_utc.tzinfo is None:
                started_at_utc = started_at_utc.astimezone(pytz.utc)
                
            finished_at_utc = context.finished_at
            if finished_at_utc and finished_at_utc.tzinfo is None:
                finished_at_utc = finished_at_utc.astimezone(pytz.utc)

            if existing:
                existing.status = status_val
                if started_at_utc:
                    existing.started_at = started_at_utc
                if finished_at_utc:
                    existing.finished_at = finished_at_utc
                existing.error_message = context.error or existing.error_message
                existing.extra_json = extra_json_str
            else:
                record = RunRecord(
                    run_id=context.run_id,
                    started_at=started_at_utc or datetime.now(pytz.utc),
                    finished_at=finished_at_utc,
                    status=status_val,
                    articles_found=context.result.get("articles_fetched", 0),
                    articles_pushed=context.result.get("articles_pushed", 0),
                    error_message=context.error,
                    extra_json=extra_json_str,
                )
                db.add(record)
            db.commit()
    except Exception as e:
        logging.error(f"Failed to sync TaskContext {context.run_id} to DB: {e}")


def recover_running_tasks() -> None:
    """服务重启后，自动从 DB 中恢复 pending, running, retrying 状态的旧任务为 failed，防止状态卡死"""
    try:
        # 释放残留的数据库锁，防止重启后无法触发任务
        DbLockManager.release("workflow_run")
    except Exception as e:
        logging.error(f"Failed to release residual DB locks: {e}")

    try:
        with get_db() as db:
            records = db.query(RunRecord).filter(
                RunRecord.status.in_(["pending", "running", "retrying"])
            ).all()
            if records:
                logging.info(f"Found {len(records)} pending/running/retrying tasks in DB on startup. Recovering to failed.")
                now_utc = datetime.now(pytz.utc)
                for r in records:
                    r.status = RunStatusEnum.failed
                    r.finished_at = now_utc
                    r.error_message = "Task failed due to server restart recovery"
                    
                    # Update state in extra_json to failed as well
                    extra = {}
                    if r.extra_json:
                        try:
                            extra = json.loads(r.extra_json)
                        except Exception:
                            pass
                    extra["state"] = "failed"
                    extra["progress"] = 100
                    extra["message"] = "服务重启，任务已恢复为失败状态"
                    r.extra_json = json.dumps(extra, ensure_ascii=False)
                db.commit()
    except Exception as e:
        logging.error(f"Failed to recover active tasks on startup: {e}")


def _append_run_history(result: dict) -> None:
    """将工作流运行结果写入 run_records 表。"""
    run_id = result.get("run_id", "")
    if not run_id:
        logging.warning("_append_run_history: result 缺少 run_id，跳过")
        return

    now_utc = datetime.now(pytz.utc)
    status_str = result.get("status", "error")

    # 构建 extra_json：存储完整 result 中的附加字段
    extra_fields = {}
    for key in ("token_usage", "report_content", "articles", "failed_sources",
                "notify_failed", "report_content_truncated"):
        if key in result:
            extra_fields[key] = result[key]

    # Integrate with TaskContext from registry
    context = registry.get(run_id)
    if context:
        extra_fields["state"] = context.state.value
        extra_fields["stage"] = context.stage
        extra_fields["progress"] = context.progress
        extra_fields["message"] = context.message
    else:
        # Fallback if context not in registry
        if status_str in ("success", "no_content", "skipped"):
            extra_fields["state"] = "success"
        else:
            extra_fields["state"] = "failed"
        extra_fields["stage"] = ""
        extra_fields["progress"] = 100
        extra_fields["message"] = "运行结束"

    extra_json_str = json.dumps(extra_fields, ensure_ascii=False, default=str) if extra_fields else None

    # ── token_usage 落盘准备 ──────────────────────────────
    token_usage_data = result.get("token_usage") or {}
    total_s1 = token_usage_data.get("stage1", {}).get("total_tokens", 0)
    total_s2 = token_usage_data.get("stage2", {}).get("total_tokens", 0)
    llm_model_str = (
        get_settings().xiaomi_model
        or get_settings().ollama_model
        or "unknown"
    )
    # ── 结束 ─────────────────────────────────────────────

    try:
        with get_db() as db:
            existing = db.query(RunRecord).filter(RunRecord.run_id == run_id).first()
            if existing:
                # 更新已有记录
                existing.finished_at = now_utc
                # Keep compatibility with existing status (e.g. no_content, error, success)
                existing.status = status_str
                existing.articles_found = result.get("articles_fetched", 0)
                existing.articles_pushed = result.get("articles_pushed", 0)
                existing.error_message = result.get("error_message") or existing.error_message
                existing.extra_json = extra_json_str
                # token_usage 落盘
                existing.token_usage  = token_usage_data if token_usage_data else None
                existing.total_tokens = total_s1 + total_s2
                existing.llm_model    = llm_model_str
            else:
                record = RunRecord(
                    run_id=run_id,
                    started_at=now_utc,
                    finished_at=now_utc,
                    status=status_str,
                    articles_found=result.get("articles_fetched", 0),
                    articles_pushed=result.get("articles_pushed", 0),
                    articles_skipped=0,
                    error_message=result.get("error_message"),
                    extra_json=extra_json_str,
                    # token_usage 落盘
                    token_usage=token_usage_data if token_usage_data else None,
                    total_tokens=total_s1 + total_s2,
                    llm_model=llm_model_str,
                )
                db.add(record)
            db.commit()
    except Exception as e:
        logging.error(f"Failed to persist run history to database: {e}")

    # PROD-3: 写入后自动旋转
    _trim_run_history_db()


def load_run_history(limit: int = 10) -> list:
    """从 run_records 表读取最近 N 次运行历史（最多 50 条）"""
    limit = max(0, min(50, int(limit)))
    try:
        with get_db() as db:
            rows = db.query(RunRecord).order_by(
                RunRecord.started_at.desc()
            ).limit(limit).all()
            return [row.to_dict() for row in rows]
    except Exception as e:
        logging.warning(f"Failed to read run history from database: {e}")
        return []


def _load_all_feeds_raw() -> list:
    """Helper to load all feeds from feeds.json with fallback to default FEEDS."""
    if not os.path.exists(FEEDS_FILE):
        default_feeds = []
        for f in get_settings().feeds:
            item = f.copy()
            item["enabled"] = True
            item["description"] = f.get("description", f"{f['name']} 官方资讯")
            default_feeds.append(item)
        return default_feeds
    try:
        with open(FEEDS_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception as e:
        logging.error(f"Failed to read feeds.json: {e}")
        return []


def _save_feeds_atomic(feeds: list) -> None:
    """Helper to save feeds atomically to feeds.json."""
    tmp_file = f"{FEEDS_FILE}.tmp"
    with open(tmp_file, "w", encoding="utf-8") as f:
        json.dump(feeds, f, ensure_ascii=False, indent=2)
    os.replace(tmp_file, FEEDS_FILE)


def safe_parse_llm_json(raw: str, article_id: str = "") -> dict | list | None:
    """
    安全解析 LLM 返回的 JSON。
    - 自动剥离 Markdown 代码块包裹（```json ... ```）
    - 提取首个 {...} 或 [...] 块
    - 解析失败时返回 None（不抛出，交给调用方决定降级策略）
    """
    if not raw or not raw.strip():
        logging.error(f"[Parser] article_id={article_id} LLM 返回空字符串，跳过解析")
        return None

    # 检测是否为错误文本（非 JSON 内容的已知模式）
    ERROR_PATTERNS = [
        "too many requests", "rate limit", "request failed",
        "internal server error", "bad gateway", "service unavailable",
    ]
    if any(p in raw.lower() for p in ERROR_PATTERNS):
        logging.error(
            f"[Parser] article_id={article_id} 检测到 LLM 返回的是错误文本而非 JSON，"
            f"拒绝解析并向上抛出: {raw[:80]}"
        )
        # 绝对禁止将错误文本传入 json.loads，直接抛出网络异常
        raise LLMNetworkError(f"LLM 返回错误文本（非 JSON）: {raw[:80]}")

    text = raw.strip()
    # 剥离 Markdown 代码块
    md_match = re.search(r"```(?:json)?\s*([\s\S]+?)\s*```", text)
    if md_match:
        text = md_match.group(1).strip()
    # 提取首个 JSON 对象或数组
    brace = re.search(r"(\{[\s\S]*\}|\[[\s\S]*\])", text)
    if brace:
        text = brace.group(1)

    try:
        return json.loads(text)
    except json.JSONDecodeError as e:
        logging.error(
            f"[Parser] article_id={article_id} JSON 解析失败: {e}，原始片段: {text[:120]}"
        )
        return None


def _mark_article_status(db, article_id: str, status: str) -> None:
    """
    用 SQLAlchemy 更新对应记录的 status 字段为 FAILED / SKIP 等状态。
    """
    if not db:
        return
    try:
        from db.models import Article
        article = None
        if isinstance(article_id, int) or (isinstance(article_id, str) and article_id.isdigit()):
            article = db.query(Article).filter(Article.id == int(article_id)).first()
        if not article and isinstance(article_id, str):
            article = db.query(Article).filter(Article.url == article_id).first()

        if article:
            if hasattr(article, "status"):
                article.status = status
            db.commit()
    except Exception as e:
        logging.warning(f"[_mark_article_status] Failed to mark status '{status}' for article_id={article_id}: {e}")
        try:
            db.rollback()
        except Exception:
            pass


def _run_workflow_inner(
    dry_run: bool = False,
    interest_override: str = "",
    exclude_override: str = "",
    run_id: str = None
) -> dict:
    from core.config import load_filter_preferences_from_file
    settings = get_settings()
    file_prefs = load_filter_preferences_from_file()
    if file_prefs:
        settings.filter_preferences = file_prefs

    setup_logging()
    if not run_id:
        run_id = _now_run_id()
    context = registry.get(run_id)
    if not context:
        context = TaskContext(run_id=run_id, state=TaskState.PENDING)
        registry.set(run_id, context)
    try:
        context.transition(TaskState.RUNNING)
    except ValueError:
        pass
    context.stage = "scraping"
    context.progress = 10
    context.message = "开始抓取数据..."
    sync_task_to_db(context)
    token = _current_run_id.set(run_id)
    
    active_runs.inc()
    try:
        result = {
            "run_id": run_id,
            "status": "error",
            "articles_fetched": 0,
            "articles_pushed": 0,
            "failed_sources": [],
            "token_usage": {"stage1": {}, "stage2": {}},
            "report_content": "",
            "error_message": "",
            "articles": [],
            "notify_failed": False,
        }

        with _run_token_usage_lock:
            _run_token_usage[run_id] = {
                "stage1": {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0},
                "stage2": {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0}
            }

        logging.info("AI news workflow started (Agent Mode)")
        
        with tracer.start_as_current_span("agent_run") as agent_span:
            news_agent = build_news_agent()
            response = news_agent.run("执行本次资讯采集推送任务")
            # Record news_agent token metrics
            if response and hasattr(response, 'metrics') and response.metrics:
                input_tokens = getattr(response.metrics, 'input_tokens', 0) or 0
                output_tokens = getattr(response.metrics, 'output_tokens', 0) or 0
                total_tokens = getattr(response.metrics, 'total_tokens', 0) or 0
                record_token_usage("stage2", input_tokens, output_tokens, total_tokens)
            agent_output = response.content
            logging.info(f"Agent raw response: {agent_output}")

            # Parse selected articles from agent JSON output safely
            parsed_articles = safe_parse_llm_json(agent_output)
            if parsed_articles is None:
                logging.warning("[Article] JSON 解析失败或 LLM 返回错误，标记 SKIP")
                parsed_articles = []
            elif isinstance(parsed_articles, dict):
                parsed_articles = [parsed_articles]

            # Normalize fields with single-article fault isolation
            selected_articles = []
            processed_ok = 0
            processed_skip = 0
            processed_fail = 0

            from db import get_db
            try:
                db_ctx = get_db()
            except Exception:
                db_ctx = None

            db = db_ctx.__enter__() if db_ctx else None
            try:
                for item in parsed_articles:
                    article_id = item.get("id") or item.get("url") or item.get("link", "unknown")
                    try:
                        if not item.get("link") and item.get("url"):
                            item["link"] = item["url"]
                        if "rewritten_content" in item:
                            item["body_text"] = item["rewritten_content"]
                        elif "body_text" in item:
                            item["rewritten_content"] = item["body_text"]

                        selected_articles.append(item)
                        processed_ok += 1

                    except LLMNetworkError as e:
                        _mark_article_status(db, article_id, "FAILED")
                        logging.error(
                            f"[Article] id={article_id} LLM 网络错误，已标记 FAILED，继续下一篇。原因: {e}"
                        )
                        processed_fail += 1
                        continue

                    except Exception as e:
                        _mark_article_status(db, article_id, "FAILED")
                        logging.error(
                            f"[Article] id={article_id} 未知异常，已标记 FAILED，"
                            f"继续下一篇。原因: {type(e).__name__}: {e}",
                            exc_info=True,
                        )
                        processed_fail += 1
                        continue
            finally:
                if db_ctx and db:
                    db_ctx.__exit__(None, None, None)

            logging.info(
                f"[Batch] 全部文章处理完成: 成功={processed_ok}, "
                f"跳过={processed_skip}, 失败={processed_fail}"
            )

            result["articles_fetched"] = 20

            # Push count controls
            T1_MIN = get_settings().t1_min
            T1_MAX = get_settings().t1_max
            T2_MIN = get_settings().t2_min
            T2_MAX = get_settings().t2_max

            t1_articles = [a for a in selected_articles if a.get('tier') == 'T1']
            t2_articles = [a for a in selected_articles if a.get('tier') == 'T2']

            # Truncation
            t1_articles = t1_articles[:T1_MAX]
            t2_articles = t2_articles[:T2_MAX]

            # Log warnings if count is below minimum
            if len(t1_articles) < T1_MIN:
                logging.warning(f"T1 仅有 {len(t1_articles)} 篇，低于最小值 {T1_MIN}")
            if len(t2_articles) < T2_MIN:
                logging.warning(f"T2 仅有 {len(t2_articles)} 篇，低于最小值 {T2_MIN}")

            selected_articles = t1_articles + t2_articles

            # UPGRADE-04: 语义去重（基于标题向量相似度，避免同事件多次推送）
            reset_semantic_session()
            _deduped = []
            for _a in selected_articles:
                if is_semantically_duplicate(_a.get('title', '')):
                    logging.info(f"语义去重命中：跳过同事件重复报道: {_a.get('title', '')}")
                    continue
                _deduped.append(_a)
            selected_articles = _deduped

            if not selected_articles:
                result["status"] = "no_content"
                context = registry.get(run_id)
                if context:
                    try:
                        context.transition(TaskState.SUCCESS)
                    except ValueError:
                        pass
                    context.progress = 100
                    context.message = "Agent 运行完成，但没有要推送的文章"
                    sync_task_to_db(context)
                return result

            # Construct markdown report
            t1_report_lines = []
            t2_report_lines = []
            t1_idx = 1
            t2_idx = 1
            
            for a in selected_articles:
                tier = a.get('tier', 'T2')
                title = a.get('title', '无标题')
                link = a.get('link', '')
                source = a.get('source', '未知信源')
                import pytz
                _cst = pytz.timezone("Asia/Shanghai")

                # 先读取 published_time，ai_news_bot.py 已标准化为 datetime 格式
                # 应对内存缓存可能丢失的 published_time 和 published_parsed
                _pt = a.get('published_time') or a.get('published_parsed')
                if not _pt:
                    try:
                        from core.news_agent import _fetched_articles_cache
                        orig_a = _fetched_articles_cache.get(link)
                        if orig_a:
                            _pt = orig_a.get('published_time') or orig_a.get('published_parsed')
                    except Exception:
                        pass

                # 获取 pushed_at (数据库)
                if not _pt and link:
                    try:
                        from db import get_db, Article
                        with get_db() as db:
                            db_art = db.query(Article).filter(Article.url == link).first()
                            if db_art and db_art.pushed_at:
                                _pt = db_art.pushed_at
                    except Exception as e:
                        logging.warning(f"数据库查询发布时间失败: {e}")

                if isinstance(_pt, datetime):
                    # 若 datetime，转换为北京时间格式
                    if _pt.tzinfo is None:
                        _pt = _pt.replace(tzinfo=pytz.utc)
                    published = _pt.astimezone(_cst).strftime("%Y-%m-%d %H:%M CST")
                elif _pt and (hasattr(_pt, 'tm_year') or (isinstance(_pt, (tuple, list)) and len(_pt) >= 9)):
                    # 若 struct_time tuple / list，手动转换
                    import calendar
                    ts = calendar.timegm(tuple(_pt)[:9])
                    published = datetime.fromtimestamp(ts, tz=_cst).strftime("%Y-%m-%d %H:%M CST")
                else:
                    # 兜底：显示推送时间
                    published = datetime.now(_cst).strftime("%Y-%m-%d %H:%M CST") + "（推送时间）"
                rewritten = a.get('rewritten_content', '') or a.get('body_text', '') or '无正文'
                
                line = (
                    f"### {t1_idx if tier == 'T1' else t2_idx}. {title}\n"
                    f"- **来源**：{source}\n"
                    f"- **链接**：{link}\n"
                    f"- **时间**：{published}\n"
                    f"- **核心事实**：{rewritten}\n"
                )
                if tier == 'T1':
                    t1_report_lines.append(line)
                    t1_idx += 1
                else:
                    t2_report_lines.append(line)
                    t2_idx += 1
                    
            report_sections = []
            if t1_report_lines:
                report_sections.append("## 🔬 T1 核心情报\n\n" + "\n".join(t1_report_lines))
            if t2_report_lines:
                report_sections.append("## 📰 T2 行业速递\n\n" + "\n".join(t2_report_lines))
                
            final_report = "\n\n".join(report_sections) if report_sections else "本时段未监测到核心官方 AI 技术情报。"

        # Push stage
        context = registry.get(run_id)
        if context:
            context.stage = "notify"
            context.progress = 80
            context.message = "Agent 决策与改写完成，开始发送推送..."
            sync_task_to_db(context)
        channels = [ReturnOnlyChannel()] if dry_run else None

        if dry_run:
            logging.info("dry-run 模式，跳过去重库写入")
        else:
            logging.info("正式运行模式，先保存去重记录再执行推送")
            DeduplicationService.save_sent_urls(selected_articles)
            # UPGRADE-04: 写入语义去重向量索引
            try:
                add_articles_to_index(selected_articles)
            except Exception as _e:
                logging.warning(f"语义去重索引更新失败（不影响本次推送）: {_e}")

        pushed_success = NotificationService.send(
            content=final_report,
            title="AI 行业情报",
            articles=selected_articles,
            run_id=run_id,
            channels=channels
        )

        sent_count = len(selected_articles) if pushed_success else 0
        result["status"] = "success" if pushed_success else "error"
        result["articles_pushed"] = sent_count
        result["report_content"] = final_report
        result["articles"] = _compact_articles(selected_articles)
        if not pushed_success:
            result["error_message"] = "No notification channel accepted the report."
            result["notify_failed"] = True

        # Increment articles_processed metric
        if pushed_success:
            for a in selected_articles:
                articles_processed.labels(tier=a.get('tier', 'T2'), source=a.get('source', '未知信源')).inc()

        # Sync the final context success state
        context = registry.get(run_id)
        if context:
            try:
                context.transition(TaskState.SUCCESS if pushed_success else TaskState.FAILED)
            except ValueError:
                pass
            context.progress = 100
            context.message = f"工作流执行成功，推送了 {sent_count} 篇文章" if pushed_success else "所有渠道推送失败"
            if not pushed_success:
                context.error = "No notification channel accepted the report."
            sync_task_to_db(context)
            
        return result
    except Exception as e:
        logging.exception("Prefect workflow execution failed")
        result["status"] = "error"
        result["error_message"] = str(e)
        context = registry.get(run_id)
        if context:
            try:
                context.transition(TaskState.FAILED)
            except ValueError:
                pass
            context.progress = 100
            context.message = f"运行失败: {e}"
            context.error = str(e)
            sync_task_to_db(context)
        return result
    finally:
        active_runs.dec()
        _current_run_id.reset(token)
        with _run_token_usage_lock:
            if run_id in _run_token_usage:
                token_data = _run_token_usage.pop(run_id)
                if 'result' in locals() and isinstance(result, dict):
                    result["token_usage"] = token_data
        try:
            _append_run_history(result)
        except Exception as e:
            logging.error(f"Failed to persist run history: {e}")


def run_workflow(
    dry_run: bool = False,
    interest_override: str = "",
    exclude_override: str = "",
    already_marked_running: bool = False,
    run_id: str = None,
) -> dict:
    if not run_id:
        run_id = _now_run_id()

    if not already_marked_running:
        context = registry.try_acquire_run(run_id)
        if not context:
            logging.warning("工作流已在运行中，本次调用跳过")
            return {
                "run_id": datetime.now(timezone.utc).isoformat(),
                "status": "skipped",
                "articles_fetched": 0,
                "articles_pushed": 0,
                "failed_sources": [],
                "token_usage": {},
                "report_content": "",
                "error_message": "已有工作流实例正在运行，本次请求已跳过，请稍后重试"
            }
        sync_task_to_db(context)

    lock_acquired = DbLockManager.acquire("workflow_run", ttl_seconds=3600)
    if not lock_acquired:
        logging.warning("工作流已有实例正在运行（DB 锁已被占用），本次调用跳过")
        context = registry.get(run_id)
        if context:
            try:
                context.transition(TaskState.FAILED)
            except ValueError:
                pass
            context.progress = 100
            context.message = "DB 锁已被占用，已有工作流正在运行"
            context.error = "DB lock acquired by another instance"
            sync_task_to_db(context)
        registry.pop(run_id)
        return {
            "run_id": datetime.now(timezone.utc).isoformat(),
            "status": "skipped",
            "articles_fetched": 0,
            "articles_pushed": 0,
            "failed_sources": [],
            "token_usage": {},
            "report_content": "",
            "error_message": "已有工作流实例正在运行，本次请求已跳过，请稍后重试"
        }

    try:
        logging.info(f"DB 锁已获取，开始执行工作流 (dry_run={dry_run})")
        return _run_workflow_inner(dry_run, interest_override, exclude_override, run_id=run_id)
    finally:
        DbLockManager.release("workflow_run")
        registry.pop(run_id)


def _scheduled_job_worker() -> None:
    run_id = _now_run_id()
    context = registry.try_acquire_run(run_id)
    if not context:
        logging.warning("定时任务已跳过：工作流实例已在运行中")
        return
    sync_task_to_db(context)
    run_workflow(dry_run=False, already_marked_running=True, run_id=run_id)


@app.get("/", response_class=HTMLResponse)
async def dashboard():
    """提供前端控制台页面"""
    try:
        with open(DASHBOARD_FILE, "r", encoding="utf-8") as f:
            return HTMLResponse(content=f.read())
    except FileNotFoundError:
        return HTMLResponse(content="<h1>dashboard.html 未找到，请确认文件存在于脚本同目录下</h1>",
                           status_code=404)


@app.get("/logs")
async def get_logs(lines: int = 100):
    """
    返回 agent.log 的最后 N 行日志内容。
    lines 参数默认 100，最大 500。
    返回: {"lines": ["2026-05-30 ...", ...], "total_returned": N}
    """
    log_path = os.path.join(BASE_DIR, "logs", "agent.log")
    if not os.path.exists(log_path):
        return {"lines": [], "total_returned": 0}
    lines = min(lines, 500)
    try:
        with open(log_path, "r", encoding="utf-8", errors="replace") as f:
            all_lines = f.readlines()
        result_lines = [l.rstrip("\n") for l in all_lines[-lines:]]
        return {"lines": result_lines, "total_returned": len(result_lines)}
    except Exception as e:
        logging.warning(f"Failed to read log file: {e}")
        return {"lines": [], "total_returned": 0}


@app.get("/status", dependencies=[Depends(verify_agent_token)])
async def get_status():
    """运行状态端点，含当前任务状态和最近一次运行摘要"""
    last_run = None
    history_count = 0
    cumulative_pushed = 0
    total_runs = 0
    last_notify_result = None
    total_tokens_all = 0
    try:
        with get_db() as db:
            id_col = getattr(RunRecord, 'id', RunRecord.run_id)
            total_pushed = db.query(func.sum(RunRecord.articles_pushed)).scalar() or 0
            total_runs = db.query(func.count(id_col)).scalar() or 0
            total_tokens_all = int(db.query(func.sum(RunRecord.total_tokens)).scalar() or 0)
            history_count = total_runs
            cumulative_pushed = int(total_pushed)

            latest = db.query(RunRecord).order_by(
                RunRecord.started_at.desc()
            ).first()
        if latest:
            latest_dict = latest.to_dict()
            last_run = {
                "run_id": latest.run_id,
                "status": latest.status.value if hasattr(latest.status, 'value') else latest.status,
                "articles_pushed": latest.articles_pushed,
            }
            # 从 extra_json 中读取 notify_failed 状态
            notify_failed = latest_dict.get("notify_failed")
            if notify_failed is not None:
                last_notify_result = "failed" if notify_failed else "success"
            else:
                status_val = latest.status.value if hasattr(latest.status, 'value') else latest.status
                if status_val == "success":
                    last_notify_result = "success"
                elif status_val == "error" and latest.error_message == "No notification channel accepted the report.":
                    last_notify_result = "failed"
    except Exception:
        pass

    scheduler_config = _load_scheduler_config()
    next_run = None
    try:
        job = scheduler.get_job('main_workflow')
        if job and job.next_run_time:
            next_run = job.next_run_time.isoformat()
    except Exception:
        pass
    
    dedup_health = {}
    try:
        dedup_health = DeduplicationService.health_check()
    except Exception as e:
        logging.error(f"Failed to fetch deduplication health status: {e}")

    semantic_health = {}
    try:
        semantic_health = semantic_dedup_health()
    except Exception as e:
        logging.error(f"Failed to fetch semantic dedup health status: {e}")

    return {
        "is_running": registry.is_any_running(),
        "scheduler_running": scheduler.running,
        "last_run": last_run,
        "last_notify_result": last_notify_result,
        "history_count": history_count,
        "cumulative_pushed": int(cumulative_pushed),
        "total_runs": int(total_runs),
        "total_tokens_all": int(total_tokens_all),
        "scheduler_enabled": scheduler_config.get("enabled", False),
        "scheduler_next_run": next_run,
        "scheduler_mode": scheduler_config.get("mode", "absolute"),
        "next_run_time": next_run,
        "dedup_health": dedup_health,
        **dedup_health,
        "semantic_dedup_health": semantic_health,
    }


@app.get("/health")
async def health_check():
    """健康检查端点，供 Docker/K8s/Nginx 使用（无需鉴权）"""
    return {
        "status": "ok",
        "timestamp": datetime.now(pytz.utc).isoformat(),
        "version": app.version,
        "scheduler_running": scheduler.running,
    }


@app.post("/shutdown")
async def shutdown_server(_=Depends(verify_agent_token)):
    """关闭服务器（异步，约1秒后退出进程）"""
    import threading
    def _do_shutdown():
        import time
        time.sleep(0.8)
        os._exit(0)
    threading.Thread(target=_do_shutdown, daemon=True).start()
    return {"status": "shutting_down", "message": "服务将在 1 秒内关闭"}


@app.get("/history")
async def get_history(limit: int = 10):
    """返回最近 N 次运行历史（最多 50 条）"""
    return load_run_history(limit=limit)


@app.get("/run/status/{run_id}", dependencies=[Depends(verify_agent_token)])
async def get_run_status(run_id: str):
    """查询指定任务运行状态，从 DB 读取，不再依赖内存"""
    try:
        with get_db() as db:
            record = db.query(RunRecord).filter(RunRecord.run_id == run_id).first()
            if not record:
                raise HTTPException(status_code=404, detail=f"Run ID {run_id} not found")
            return record.to_dict()
    except HTTPException:
        raise
    except Exception as e:
        logging.error(f"Failed to query run status for run_id {run_id}: {e}")
        raise HTTPException(status_code=500, detail="Database query failed")


@app.post("/run")
@limiter.limit("6/hour")
async def trigger_run(request: Request, background_tasks: BackgroundTasks, _=Depends(verify_agent_token)):
    """手动触发正式推送（异步后台执行）"""
    run_id = _now_run_id()
    context = registry.try_acquire_run(run_id)
    if not context:
        return JSONResponse(status_code=409, content={"status": "skipped", "message": "工作流已在运行中，请稍后再试"})
    
    sync_task_to_db(context)
    background_tasks.add_task(run_workflow, dry_run=False, already_marked_running=True, run_id=run_id)
    return {"status": "triggered", "run_id": run_id, "message": "正式运行已触发，请通过 /run/status 或 /history 查看结果"}


@app.post("/run/dry-run", dependencies=[Depends(verify_agent_token)])
@limiter.limit("20/hour")
async def trigger_dry_run(request: Request):
    """手动触发试运行（dry-run，不推送，不写去重库，同步返回）"""
    run_id = _now_run_id()
    context = registry.try_acquire_run(run_id)
    if not context:
        return JSONResponse(
            status_code=409,
            content={"status": "skipped", "message": "工作流正在运行中，请稍后重试"}
        )
    sync_task_to_db(context)
    try:
        loop = asyncio.get_event_loop()
        result = await loop.run_in_executor(
            None,
            lambda: run_workflow(dry_run=True, already_marked_running=True, run_id=run_id)
        )
        return JSONResponse(content=result)
    except Exception as e:
        logging.exception("dry-run 同步执行失败")
        return JSONResponse(
            status_code=500,
            content={"status": "error", "message": str(e)}
        )
    finally:
        registry.pop(run_id)


@app.post("/run/dry-run/custom")
@limiter.limit("20/hour")
async def trigger_dry_run_custom(
    request: Request,
    interest_focus: str = "",
    exclude_topics: str = "",
    _=Depends(verify_agent_token),
):
    """带自定义筛选偏好的试运行（同步返回）"""
    run_id = _now_run_id()
    context = registry.try_acquire_run(run_id)
    if not context:
        return JSONResponse(status_code=409, content={"status": "skipped", "message": "工作流已在运行中，请稍后再试"})
    sync_task_to_db(context)
    try:
        loop = asyncio.get_event_loop()
        result = await loop.run_in_executor(
            None,
            lambda: run_workflow(
                dry_run=True,
                interest_override=interest_focus,
                exclude_override=exclude_topics,
                already_marked_running=True,
                run_id=run_id
            )
        )
        return result
    finally:
        registry.pop(run_id)


# ---- Feeds 管理 ----

@app.get("/feeds")
async def list_feeds():
    return _load_all_feeds_raw()


@app.post("/feeds")
async def add_feed(request: Request, _=Depends(verify_agent_token)):
    body = await request.json()
    feeds = _load_all_feeds_raw()

    VALID_TYPES = {"rss", "atom", "rsshub", "tsshub"}
    feed_type = body.get("type", "rss")
    if feed_type not in VALID_TYPES:
        raise HTTPException(status_code=400, detail=f"不支持的信源类型 '{feed_type}'，支持的类型：{VALID_TYPES}")

    # tsshub/rsshub 类型必须提供 route 字段
    if feed_type in ("rsshub", "tsshub") and not body.get("route", "").strip():
        raise HTTPException(status_code=400, detail="rsshub/tsshub 类型信源必须填写 route 字段（如 /anthropic/news）")

    url = body.get("url", "").strip()
    route = body.get("route", "").strip()

    if feed_type in ("rss", "atom") and not url:
        raise HTTPException(status_code=400, detail="url 不能为空")

    if url and any(f.get("url") == url for f in feeds):
        raise HTTPException(status_code=409, detail="该 URL 已存在")
    if route and any(f.get("route") == route for f in feeds):
        raise HTTPException(status_code=409, detail="该 Route 已存在")

    new_feed = {
        "name": body.get("name", url or route),
        "url": url,
        "route": route,
        "type": feed_type,
        "enabled": body.get("enabled", True),
        "description": body.get("description", ""),
    }
    feeds.append(new_feed)
    _save_feeds_atomic(feeds)
    from core.config import reload_settings; reload_settings()
    return {"status": "ok", "feed": new_feed}


@app.patch("/feeds/{feed_url:path}")
async def update_feed(feed_url: str, request: Request, _=Depends(verify_agent_token)):
    feeds = _load_all_feeds_raw()
    body = await request.json()
    for f in feeds:
        if (f.get("url") or f.get("route")) == feed_url:
            for k, v in body.items():
                if k not in ("url", "route"):
                    f[k] = v
            _save_feeds_atomic(feeds)
            from core.config import reload_settings; reload_settings()
            return {"status": "ok", "feed": f}
    raise HTTPException(status_code=404, detail="Feed 未找到")


@app.put("/feeds/{feed_url:path}")
async def toggle_feed(feed_url: str, enabled: bool, _=Depends(verify_agent_token)):
    feeds = _load_all_feeds_raw()
    for f in feeds:
        if f.get("name") == feed_url or (f.get("url") or f.get("route")) == feed_url:
            f["enabled"] = enabled
            _save_feeds_atomic(feeds)
            from core.config import reload_settings; reload_settings()
            return {"status": "ok", "feed": f}
    raise HTTPException(status_code=404, detail="Feed 未找到")


@app.delete("/feeds/{feed_url:path}")
async def delete_feed(feed_url: str, _=Depends(verify_agent_token)):
    feeds = _load_all_feeds_raw()
    new_feeds = [
        f for f in feeds
        if f.get("name") != feed_url and (f.get("url") or f.get("route")) != feed_url
    ]
    if len(new_feeds) == len(feeds):
        raise HTTPException(status_code=404, detail="Feed 未找到")
    _save_feeds_atomic(new_feeds)
    from core.config import reload_settings; reload_settings()
    return {"status": "ok"}


# ---- 调度器配置 ----

SCHEDULER_CONFIG_FILE = os.path.join(BASE_DIR, "scheduler_config.json")


def _load_scheduler_config() -> dict:
    defaults = {
        "enabled": True,
        "mode": "absolute",
        "absolute_times": ["08:00", "20:00"],
        "times": ["08:00", "20:00"],
        "interval_seconds": 7200,
    }
    if not os.path.exists(SCHEDULER_CONFIG_FILE):
        return defaults
    try:
        with open(SCHEDULER_CONFIG_FILE, "r", encoding="utf-8") as f:
            cfg = json.load(f)
        if "enabled" not in cfg:
            cfg["enabled"] = defaults["enabled"]
        if "mode" not in cfg:
            cfg["mode"] = defaults["mode"]
        if "absolute_times" not in cfg and "times" in cfg:
            cfg["absolute_times"] = cfg["times"]
        elif "times" not in cfg and "absolute_times" in cfg:
            cfg["times"] = cfg["absolute_times"]
        if "absolute_times" not in cfg:
            cfg["absolute_times"] = defaults["absolute_times"]
            cfg["times"] = defaults["times"]
        if "interval_seconds" not in cfg:
            cfg["interval_seconds"] = defaults["interval_seconds"]
        return cfg
    except Exception:
        return defaults


def _save_scheduler_config(cfg: dict) -> None:
    tmp = SCHEDULER_CONFIG_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(cfg, f, ensure_ascii=False, indent=2)
    os.replace(tmp, SCHEDULER_CONFIG_FILE)


def _apply_scheduler_config(cfg: dict) -> None:
    """根据 cfg 重新注册所有定时任务"""
    configure_scheduler()


@app.get("/config/scheduler")
async def get_scheduler_config():
    return _load_scheduler_config()


@app.post("/config/scheduler")
async def update_scheduler_config(request: Request, _=Depends(verify_agent_token)):
    body = await request.json()
    cfg = _load_scheduler_config()
    if "enabled" in body:
        cfg["enabled"] = bool(body["enabled"])
    if "mode" in body:
        cfg["mode"] = str(body["mode"])
    if "absolute_times" in body:
        times = body["absolute_times"]
        if isinstance(times, list):
            cfg["absolute_times"] = [str(t) for t in times]
            cfg["times"] = [str(t) for t in times]
    elif "times" in body:
        times = body["times"]
        if isinstance(times, list):
            cfg["times"] = [str(t) for t in times]
            cfg["absolute_times"] = [str(t) for t in times]
    if "interval_seconds" in body:
        try:
            cfg["interval_seconds"] = int(body["interval_seconds"])
        except (ValueError, TypeError):
            pass

    _save_scheduler_config(cfg)
    # 重新配置 APScheduler job
    configure_scheduler()
    return {"status": "ok", "config": cfg}


# ---- 去重管理（GAP-01: 基于 SQLAlchemy ORM） ----

@app.get("/dedup")
async def list_dedup(page: int = 1, page_size: int = 20, url: str = ""):
    """返回去重库列表，支持分页和 URL 搜索"""
    from db import get_db, Article

    with get_db() as db:
        query = db.query(Article).order_by(Article.pushed_at.desc())
        if url:
            query = query.filter(Article.url.ilike(f"%{url}%"))
        total = query.count()
        items = query.offset((page - 1) * page_size).limit(page_size).all()
        items_list = [item.to_dict() for item in items]
    # 同时返回 items 和 records 确保对前端的最大兼容性
    return {"total": total, "page": page, "page_size": page_size, "items": items_list, "records": items_list}

@app.delete("/dedup")
async def delete_dedup_entry(url: str, _=Depends(verify_agent_token)):
    """从去重库中删除单条 URL"""
    result = DeduplicationService.delete_record(url)
    if not result.get("deleted"):
        raise HTTPException(status_code=404, detail="URL 不在去重库中")
    return {"status": "ok", "deleted": url}

@app.delete("/dedup/all")
async def clear_dedup(_=Depends(verify_agent_token)):
    """清空全部去重记录"""
    DeduplicationService.clear_all()
    return {"status": "ok", "message": "去重库已清空"}


@app.post("/aigc-dedup")
async def aigc_dedup_run(
    text: str = Form(None),
    file: UploadFile = File(None),
    steps: str = Form("both"),
    _=Depends(verify_agent_token),
):
    """
    AIGC两步双重去写作特征（分段交叉乱序版 v2.0）：
      Step1: AIGC-Killer-Pro 语义改写（分段隔离，交叉乱序独立调用）
      Step2: Humanize-Text NMT链（每段独立NMT中→日→中）
      Step3: Python人类噪声注入（重组后整体执行，原逻辑不变）
    steps 参数: "both"(推荐) | "step1" | "step2"
    返回: step1_result, final_result, diff_final(list),
          char_original, char_step1, char_final, elapsed
    """
    import time
    import re as _re
    start = time.time()

    # ── 1. 读取输入 ──────────────────────────────────────────────────
    if file is not None:
        raw = await file.read()
        try:
            input_text = raw.decode("utf-8")
        except Exception:
            input_text = raw.decode("gbk", errors="replace")
    elif text:
        input_text = text.strip()
    else:
        raise HTTPException(status_code=400, detail="请提供 text 字段或上传 file")
    if not input_text:
        raise HTTPException(status_code=400, detail="输入文本不能为空")

    # ── 2. 初始化 AI 服务 ─────────────────────────────────────────────
    ai_svc = AIService()
    step1_result = input_text
    final_result = input_text

    # ════════════════════════════════════════════════════════════════
    # 【核心新机制】语义分段 + 交叉乱序调度器
    # ════════════════════════════════════════════════════════════════

    def _semantic_split(text: str) -> list[str]:
        """
        按标点边界精确切分：以每个逗号、句号、问号、感叹号、省略号作为切割点，
        保留标点符号在切割单元末尾，确保每个片段是完整的最小语义单元。
        逻辑：先按自然换行分段，段内再按标点逐句/逐分句切割。
        每个片段保留原始标点，重组时原样拼接，不添加任何额外换行或空格。
        """
        import re as _re

        # 1. 先按自然换行拆段
        paras = [p.strip() for p in text.split("\n") if p.strip()]
        if not paras:
            return [text]

        segments = []
        for para in paras:
            # 2. 段内按标点切割，保留标点在片段末尾
            # 切割符：，。？！……（省略号视为一个单位）、；
            parts = _re.split(r'(?<=[，。？！……；、])', para)
            for part in parts:
                part = part.strip()
                if part:
                    segments.append(part)

        # 3. 保底：如果切割后片段数 < 3，退化为按段落返回
        if len(segments) < 3:
            return paras

        return segments

    def _interleave_order(n: int) -> list[int]:
        """
        生成交叉乱序索引：[0, n-1, 1, n-2, 2, n-3, ...]
        使每次相邻处理的两段在语义上尽量无关联。
        """
        left, right = 0, n - 1
        order = []
        while left <= right:
            order.append(left)
            if left != right:
                order.append(right)
            left += 1
            right -= 1
        return order

    def _stitch_segments(segs: list[str]) -> str:
        """
        将分段改写结果重组为完整文章。
        策略：直接用换行拼接，不做LLM二次处理，
        保留段落间的语义跳跃（这正是人类写作特征）。
        """
        return "\n".join(s for s in segs if s.strip())

    # ────────────────────────────────────────────────────────────────
    # Step1：AIGC-Killer-Pro（分段交叉乱序独立调用）
    # ────────────────────────────────────────────────────────────────
    if steps in ("both", "step1"):
        try:
            segments = _semantic_split(input_text)
            n = len(segments)
            order = _interleave_order(n)

            # 按交叉乱序处理，results 按原始索引存储
            results_s1 = [""] * n

            for idx in order:
                seg = segments[idx]
                # ★ 每段独立调用，user prompt 只包含当前段，
                #   完全不携带其他段的内容，强制LLM无全局上下文
                seg_prompt = (
                    "对下面这段文字执行以下五项强制操作，"
                    "每项都必须有可见体现，完成后只输出改写结果，不加任何说明：\n\n"
                    "① 【节奏破坏】找出文中连续出现 2 句以上、字数相近（差距 < 8 字）的句群，"
                    "把其中 1 句压缩到 12 字以内，另 1 句扩展到 40 字以上，制造明显的长短落差。\n"
                    "② 【插入主观锚点】选 1 处，插入带有说话人视角的短句，"
                    "例如\"说实话，这步棋很聪明\"\"这里有个细节很多人没注意到\"\"坦白说这并不意外\"，"
                    "风格可口语，但要贴合上下文逻辑。\n"
                    "③ 【消除连接词模板】删除或改写所有出现的\"值得注意的是\"\"总的来说\""
                    "\"不得不说\"\"与此同时\"\"综上所述\"，"
                    "替换时用具体内容承接，不用任何同义连接词填补。\n"
                    "④ 【段首多样化】如果这段以\"主语+动词\"或\"描述性短语\"开头，"
                    "改为反问、转折或直接给结论的写法。\n"
                    "⑤ 【保留不变】所有专有名词、产品名、人名、数字、引用内容一字不改。\n\n"
                    # ★ 核心隔离声明：强制LLM忘记上下文
                    "【重要限制】你只能看到也只能处理上面这段文字。"
                    "这段文字是一个独立的语义单元，你不知道它的上下文是什么，"
                    "也不需要猜测。不要试图让改写结果与任何前后文衔接。\n\n"
                    f"待改写片段：\n{seg}"
                )

                try:
                    r = await asyncio.get_event_loop().run_in_executor(
                        None, lambda p=seg_prompt: ai_svc.rewrite_content(p)
                    )
                    results_s1[idx] = r.strip() if r and len(r.strip()) >= 5 else seg
                except Exception as e:
                    logging.warning(f"[aigc-dedup] Step1 片段{idx}失败，降级: {e}")
                    results_s1[idx] = seg

            # 重组：按原始顺序拼接，段间最多做连接词缝合
            step1_result = _stitch_segments(results_s1)

        except Exception as e:
            logging.warning(f"[aigc-dedup] Step1 整体失败，降级为原文: {e}")
            step1_result = input_text

    # ────────────────────────────────────────────────────────────────
    # Step2：NMT翻译链（分段独立执行，皮层逻辑原封不动）
    # ────────────────────────────────────────────────────────────────
    if steps in ("both", "step2"):
        src2 = step1_result if steps == "both" else input_text

        def _tencent_translate(text: str, source: str, target: str) -> str:
            """腾讯云机器翻译（官方SDK），失败时返回原文。"""
            secret_id  = os.getenv("TENCENT_SECRET_ID",  "").strip()
            secret_key = os.getenv("TENCENT_SECRET_KEY", "").strip()
            if not secret_id or not secret_key:
                logging.warning("[tencent_translate] 未配置密钥，跳过翻译")
                return text
            try:
                from tencentcloud.common import credential as _tc_cred
                from tencentcloud.common.exception.tencent_cloud_sdk_exception \
                    import TencentCloudSDKException
                from tencentcloud.tmt.v20180321 import tmt_client, models as _tmt_models

                cred   = _tc_cred.Credential(secret_id, secret_key)
                client = tmt_client.TmtClient(cred, "ap-guangzhou")

                req = _tmt_models.TextTranslateRequest()
                req.SourceText = text
                req.Source     = source
                req.Target     = target
                req.ProjectId  = 0

                resp = client.TextTranslate(req)
                return resp.TargetText

            except TencentCloudSDKException as e:
                logging.warning(f"[tencent_translate] {source}->{target} SDK错误: {e}")
                return text
            except Exception as e:
                logging.warning(f"[tencent_translate] {source}->{target} 失败: {e}")
                return text

        def _inject_human_noise(text: str) -> str:
            """
            人类噪声注入层 v2：克制版。
            核心原则：
            1. 全文只做一次语气词前置，不多于一处
            2. 短评论句注入改为"内嵌式"而非独立行，
               直接拼接在某段末尾，不单独成段
            3. 段尾标点替换概率降至 15%，且全文最多触发一次
            4. 短段合并逻辑保留，但合并条件收紧
            5. 所有注入操作互斥检测：已注入过语气词的段落
               不再参与标点替换和评论句注入
            """
            import random as _rnd
            import re as _re
            _rnd.seed()
            paras = [p.strip() for p in text.split("\n") if p.strip()]
            if not paras:
                return text

            # 已注入标记集合，防止同一段被多次操作
            injected_indices = set()

            # ── 操作1：语气词前置（全文最多1次）──
            MOOD_WORDS = [
                "说实话，", "坦白说，", "其实，",
                "有意思的是，", "仔细想想，",
            ]
            _bad_starts = (
                "说实话", "坦白", "其实", "首先", "其次", "最后",
                "总的", "综上", "因此", "所以", "但是", "然而",
                "不过", "另外", "此外", "同时", "值得",
                "「", "『", "【", "\"", "'",
            )
            eligible_mood = [
                i for i, p in enumerate(paras)
                if len(p) > 40
                and not any(p.startswith(w) for w in _bad_starts)
                and not _re.match(r'^[\d\-\*\#①②③]', p)
                # 只选文章中间段落，首尾段不动
                and 0 < i < len(paras) - 1
            ]
            if eligible_mood:
                pick = _rnd.choice(eligible_mood)
                paras[pick] = _rnd.choice(MOOD_WORDS) + paras[pick]
                injected_indices.add(pick)

            # ── 操作2：段尾标点替换（全文最多1次，概率15%）──
            _end_punct_alts = ["——", "……"]
            end_punct_done = False
            for i, para in enumerate(paras):
                if end_punct_done:
                    break
                if i in injected_indices:
                    continue
                if (
                    para.endswith("。")
                    and len(para) > 30
                    # 只选含转折或评论性内容的段落
                    and any(w in para for w in ["但", "然而", "不过", "其实", "反而", "恰恰"])
                    and _rnd.random() < 0.15
                ):
                    paras[i] = para[:-1] + _rnd.choice(_end_punct_alts)
                    injected_indices.add(i)
                    end_punct_done = True

            # ── 操作3：内嵌式短评论（拼接在段落末尾，不单独成段）──
            # 改为内嵌，不插入新行，避免悬空评论句污染文章结构
            INLINE_COMMENTS = [
                "这个逻辑是说得通的。",
                "这一点其实容易被忽视。",
                "背后的逻辑并不复杂。",
                "这个方向值得盯着看。",
                "细节其实就藏在这里。",
                "这步的意图很明显。",
                "这里的设计是有道理的。",
            ]
            _trigger_words = ["意味着", "说明", "表明", "代表", "因此", "可见"]
            eligible_comment = [
                i for i, p in enumerate(paras)
                if i not in injected_indices
                and len(p) > 35
                and p.endswith("。")
                and any(w in p for w in _trigger_words)
                and 0 < i < len(paras) - 1
            ]
            if eligible_comment:
                pick = _rnd.choice(eligible_comment)
                # 直接拼接在段落末尾，不换行
                paras[pick] = paras[pick] + _rnd.choice(INLINE_COMMENTS)
                injected_indices.add(pick)

            # ── 操作4：短段合并（条件收紧）──
            merged = []
            i = 0
            while i < len(paras):
                cur = paras[i]
                if (
                    i + 1 < len(paras)
                    and len(cur) < 18          # 收紧：从25降到18
                    and len(paras[i + 1]) < 18
                    and len(cur) + len(paras[i + 1]) <= 35   # 合并上限也收紧
                    and not cur.endswith(("——", "……", "？", "！"))
                    and i not in injected_indices
                ):
                    cur_clean = cur.rstrip("。")
                    merged.append(cur_clean + "，" + paras[i + 1])
                    i += 2
                else:
                    merged.append(cur)
                    i += 1

            return "\n".join(merged)

        def _perplexity_injection(text: str) -> str:
            """
            困惑度注入层 v2：极度克制，以不破坏可读性为最高原则。
            只做两件事：
            1. 高频AI书面词替换（每段最多1次，全文最多替换5处）
            2. 子模块C省略号（全文最多1处，条件极严格）
            取消"思维落点句"独立插行——改为通过词替换自然引入停顿感。
            """
            import random as _rnd
            import re as _re

            _rnd.seed()
            paras = [p.strip() for p in text.split("\n") if p.strip()]
            if len(paras) < 2:
                return text

            def _is_protected(para: str) -> bool:
                if len(para) < 15:
                    return True
                if _re.match(r'^[\d①②③一二三]', para):
                    return True
                if any(c in para for c in ['#', '**', '`']):
                    return True
                if para.startswith('>'):
                    return True
                if 'http' in para.lower() or 'www' in para.lower():
                    return True
                if para.startswith(('「', '『', '【', '"', "'")):
                    return True
                return False

            # ── 子模块A：高频书面词替换（克制版）──
            # 原则：只替换AI最典型的"连接词/过渡词"，动词形容词不动
            # 动词形容词替换后容易产生语义漂移，风险大于收益
            CONNECT_REPLACEMENTS = {
                r"值得注意的是[，,]?": ["有个地方有意思，", "这里有个细节，", "对了，"],
                r"不得不说[，,]?": ["说真的，", "说实话，", "坦白讲，"],
                r"与此同时[，,]?": ["同时，", "这边也", "另外，"],
                r"综上所述[，,]?": ["所以，", "说到底，", "总之，"],
                r"不可否认[，,的]?": ["这点确实，", "没错，", "这是真的，"],
                r"毋庸置疑[，,]?": ["这没什么好争的，", "这是肯定的，"],
                r"由此可见[，,]?": ["这就说明，", "你看，", "由此，"],
                r"不难发现[，,]?": ["明显可以看出，", "其实能看出来，"],
                r"值得一提的是[，,]?": ["顺带说一下，", "有个点，", "对了，"],
                r"可以看出[，,]?": ["能看出来，", "显然，", "看得出，"],
            }

            global_replace_count = 0  # 全文替换次数上限
            MAX_GLOBAL = 5             # 全文最多替换5处

            for idx, para in enumerate(paras):
                if _is_protected(para):
                    continue
                if global_replace_count >= MAX_GLOBAL:
                    break
                para_replace_count = 0  # 每段最多替换1次
                for pattern, candidates in CONNECT_REPLACEMENTS.items():
                    if para_replace_count >= 1:
                        break
                    if global_replace_count >= MAX_GLOBAL:
                        break
                    if _re.search(pattern, para):
                        if _rnd.random() < 0.45:
                            para = _re.sub(
                                pattern,
                                lambda m, c=candidates: _rnd.choice(c),
                                para,
                                count=1
                            )
                            para_replace_count += 1
                            global_replace_count += 1
                paras[idx] = para

            # ── 子模块C：精准隐性省略（全文最多1次）──
            # 只在文章后半段找，且条件极严格
            half = len(paras) // 2
            for idx in range(half, len(paras) - 1):
                para = paras[idx]
                if _is_protected(para):
                    continue
                if not para.endswith("。"):
                    continue
                # 按句号切，取最后一句
                sents = [s for s in para.split("。") if s.strip()]
                if not sents:
                    continue
                last_sent = sents[-1]
                # 条件：15-45字、含评价词、无数字无英文
                if not (15 <= len(last_sent) <= 45):
                    continue
                eval_triggers = [
                    "值得", "有趣", "聪明", "精妙", "微妙",
                    "有意思", "不简单", "耐人寻味", "有点东西",
                    "说得通", "很妙", "挺有意思", "挺聪明",
                ]
                if not any(w in last_sent for w in eval_triggers):
                    continue
                if _re.search(r'[a-zA-Z0-9]', last_sent):
                    continue
                # 执行：把最后的句号换成省略号
                paras[idx] = para[:-1] + "……"
                break  # 全文只做一次

            return "\n".join(paras)


        def _nmt_chain_segment(seg_text: str) -> str:
            """
            单段NMT链：中→日→中（原_nmt_chain逻辑，对单段执行）
            按句号切分，每句独立翻译，消除LLM token概率指纹。
            """
            import re as _re
            sentences = _re.split(r'(。|！|？|…{1,2})', seg_text)
            pairs = []
            i = 0
            while i < len(sentences):
                s = sentences[i]
                if i + 1 < len(sentences) and sentences[i+1] in '。！？…':
                    pairs.append(s + sentences[i+1])
                    i += 2
                else:
                    if s.strip():
                        pairs.append(s)
                    i += 1

            if not pairs:
                return seg_text

            translated = []
            for sent in pairs:
                if not sent.strip():
                    translated.append(sent)
                    continue
                ja = _tencent_translate(sent, "zh", "ja")
                zh = _tencent_translate(ja, "ja", "zh")
                translated.append(zh)

            return "".join(translated)

        def _nmt_chain_segmented(text: str) -> str:
            """
            ★ 新版NMT链：先分段，每段独立NMT，最后重组再注入噪声。
            分段逻辑复用_semantic_split，每段NMT后语义割裂感
            比整篇NMT更强，更接近真人跳跃式写作。
            """
            segs = _semantic_split(text)
            n = len(segs)
            order = _interleave_order(n)

            results_nmt = [""] * n
            for idx in order:
                seg = segs[idx]
                try:
                    results_nmt[idx] = _nmt_chain_segment(seg)
                except Exception as e:
                    logging.warning(f"[aigc-dedup] Step2 片段{idx} NMT失败，降级: {e}")
                    results_nmt[idx] = seg

            raw = "\n".join(r for r in results_nmt if r.strip())
            # ★ noise注入在重组后整体执行一次（原Step3皮层保留）
            return _inject_human_noise(raw)

        try:
            r2 = await asyncio.get_event_loop().run_in_executor(
                None, lambda: _nmt_chain_segmented(src2)
            )
            if r2 and len(r2.strip()) >= 10:
                final_result = r2
            else:
                final_result = src2
        except Exception as e:
            logging.warning(f"[aigc-dedup] Step2 NMT分段链失败，降级: {e}")
            final_result = src2

    elif steps == "step1":
        final_result = step1_result

    try:
        final_result = _perplexity_injection(final_result)
    except Exception as _e:
        logging.warning(f"[aigc-dedup] Step4 困惑度注入失败，跳过: {_e}")

    # ── 5. 生成 diff（字符级，原逻辑不变） ───────────────────────────
    def _build_diff(orig: str, mod: str):
        out = []
        for op, i1, i2, j1, j2 in difflib.SequenceMatcher(
            None, orig, mod, autojunk=False
        ).get_opcodes():
            if op == "equal":
                out.append({"type": "equal",  "text": orig[i1:i2]})
            elif op in ("replace", "delete"):
                out.append({"type": "delete", "text": orig[i1:i2]})
                if op == "replace":
                    out.append({"type": "insert", "text": mod[j1:j2]})
            elif op == "insert":
                out.append({"type": "insert", "text": mod[j1:j2]})
        return out

    return {
        "step1_result": step1_result,
        "final_result": final_result,
        "diff_final":   _build_diff(input_text, final_result),
        "char_original": len(input_text),
        "char_step1":    len(step1_result),
        "char_final":    len(final_result),
        "elapsed":       round(time.time() - start, 1),
    }


# ---- 通知配置 ----


@app.get("/config/notification")
async def get_notification_config():
    """
    返回当前推送渠道的配置状态（敏感字段脱敏）。
    """
    def mask(s: str, keep=4) -> str:
        if not s or len(s) <= keep * 2:
            return "未设置"
        return s[:keep] + "***" + s[-keep:]

    settings = get_settings()
    wx_token = settings.wx_app_token
    wx_uid = settings.wx_uid
    api_key = settings.xiaomi_api_key
    api_base = settings.xiaomi_api_base
    webhook_url = settings.webhook_url
    webhook_type = settings.webhook_type
    wxpusher_enabled = settings.wxpusher_enabled
    model = settings.xiaomi_model

    return {
        "wxpusher": {
            "enabled": wxpusher_enabled,
            "app_token_masked": mask(wx_token),
            "uid_masked": mask(wx_uid),
            "app_token_set": bool(wx_token),
            "uid_set": bool(wx_uid)
        },
        "webhook": {
            "enabled": bool(webhook_url),
            "url": webhook_url,
            "type": webhook_type
        },
        "llm": {
            "api_base": api_base,
            "api_key_masked": mask(api_key),
            "api_key_set": bool(api_key),
            "model": model,
            "llm_provider": settings.llm_provider,
            "ollama_model": settings.ollama_model
        }
    }


@app.post("/config/notification")
async def update_notification_config(request: Request, _=Depends(verify_agent_token)):
    """
    更新推送渠道和 LLM 配置，将修改写入 .env 文件。
    """
    body = await request.json()
    settings = get_settings()
    current_data = settings.model_dump()
    
    # 映射 body 中的 key 到 Pydantic 字段 (都是 lowercase)
    field_map = {
        "wx_app_token": "wx_app_token",
        "wx_uid": "wx_uid",
        "wxpusher_enabled": "wxpusher_enabled",
        "webhook_url": "webhook_url",
        "webhook_type": "webhook_type",
        "xiaomi_api_base": "xiaomi_api_base",
        "xiaomi_api_key": "xiaomi_api_key",
        "xiaomi_model": "xiaomi_model",
        "llm_provider": "llm_provider",
        "ollama_model": "ollama_model",
    }
    
    # 填充更改
    for body_key, field_name in field_map.items():
        if body_key in body:
            value = body[body_key]
            # 如果是空字符串且原字段是非空，说明是未填写的掩码，保持不变不更新
            if value == "":
                continue
            if field_name == "wxpusher_enabled":
                current_data[field_name] = bool(value)
            else:
                current_data[field_name] = str(value).strip()

    # 1. Schema 校验
    from core.config import AppSettings
    try:
        AppSettings(**current_data)
    except ValidationError as e:
        raise HTTPException(status_code=422, detail=str(e))
        
    # 2. 识别变化，写入 env 与 DB
    db_updates = []
    env_updates = {}
    operator = request.client.host if request.client else "admin"
    
    for body_key, field_name in field_map.items():
        if body_key in body:
            value = body[body_key]
            if value == "":
                continue
            new_val = current_data[field_name]
            old_val = getattr(settings, field_name)
            if new_val != old_val:
                env_key = field_name.upper()
                env_updates[env_key] = str(new_val)
                db_updates.append((env_key, str(old_val), str(new_val)))
                
    if db_updates:
        save_env_updates(env_updates)
        for k, v in env_updates.items():
            os.environ[k] = v
        reload_settings()
        
        with get_db() as db:
            from db import ConfigAuditLog
            for key, old, new in db_updates:
                audit = ConfigAuditLog(
                    operator=operator,
                    config_key=key,
                    old_value=old,
                    new_value=new
                )
                db.add(audit)
                
    return {
        "updated": True,
        "message": "配置已写入 .env 文件并即时生效。"
    }


# ---- 筛选偏好配置 ----

@app.get("/config/filter")
async def get_filter_config_endpoint():
    return get_filter_config()


@app.post("/config/filter")
async def update_filter_config_endpoint(request: Request, _=Depends(verify_agent_token)):
    body = await request.json()
    operator = request.client.host if request.client else "admin"
    update_filter_config(body, operator=operator)
    from core.config import reload_settings; reload_settings()
    return {"status": "ok"}


# ---- 插件化通知渠道配置 (GAP-06) ----

def mask_config(channel_id: str, config: dict) -> dict:
    masked = config.copy()
    def mask(s: str) -> str:
        if not s:
            return ""
        if len(s) <= 8:
            return "***"
        return s[:4] + "***" + s[-4:]
        
    for k in list(masked.keys()):
        if k in ("app_token", "uid", "bot_token", "chat_id", "smtp_pass", "url", "webhook_url"):
            masked[k] = mask(str(masked[k]))
    return masked

@app.get("/config/channels")
async def get_channels_config_endpoint():
    """列出所有渠道及状态（敏感字段脱敏）"""
    channels_info = []
    cfg = load_channels_config()
    for ch_id, ch in ChannelRegistry.get_all_channels().items():
        ch_cfg = cfg.get(ch_id, {"config": {}}).get("config", {})
        channels_info.append({
            "id": ch_id,
            "enabled": ch.enabled,
            "config": mask_config(ch_id, ch_cfg),
            "health": ch.health_check()
        })
    return channels_info

@app.post("/config/channels/{channel_id}/test")
async def test_channel_endpoint(channel_id: str, _=Depends(verify_agent_token)):
    """发送测试消息"""
    channel = ChannelRegistry.get_channel(channel_id)
    if not channel:
        raise HTTPException(status_code=404, detail=f"Channel '{channel_id}' not found")
        
    test_msg = ChannelMessage(
        title="AI News Bot Test Notification",
        content="This is a test notification from your pluggable Channel System. If you see this, the channel is configured correctly!",
        articles=[],
        run_id="test_run",
        tier="digest"
    )
    
    success = await channel.send(test_msg)
    if success:
        return {"status": "success", "message": f"Test message sent successfully to '{channel_id}'"}
    else:
        raise HTTPException(status_code=500, detail=f"Failed to send test message to '{channel_id}'")

@app.put("/config/channels/{channel_id}")
async def update_channel_endpoint(channel_id: str, request: Request, _=Depends(verify_agent_token)):
    """启用/禁用/更新配置"""
    channel = ChannelRegistry.get_channel(channel_id)
    if not channel:
        raise HTTPException(status_code=404, detail=f"Channel '{channel_id}' not found")
        
    body = await request.json()
    cfg = load_channels_config()
    if channel_id not in cfg:
        cfg[channel_id] = {"enabled": False, "config": {}}
        
    # Update enabled status
    if "enabled" in body:
        cfg[channel_id]["enabled"] = bool(body["enabled"])
        
    # Update config dict
    if "config" in body and isinstance(body["config"], dict):
        new_config = body["config"]
        old_config = cfg[channel_id].get("config", {})
        for k, v in new_config.items():
            if isinstance(v, str) and "***" in v:
                continue
            old_config[k] = v
        cfg[channel_id]["config"] = old_config
        
    save_channels_config(cfg)
    ChannelRegistry.reload_channels()
    
    updated_channel = ChannelRegistry.get_channel(channel_id)
    updated_cfg = cfg.get(channel_id, {"config": {}}).get("config", {})
    return {
        "status": "ok",
        "channel": {
            "id": updated_channel.channel_id,
            "enabled": updated_channel.enabled,
            "config": mask_config(channel_id, updated_cfg),
            "health": updated_channel.health_check()
        }
    }


# ---- 凭据配置（API Keys 等） ----

@app.get("/api/config/credentials")
async def get_credentials(_=Depends(verify_agent_token)):
    return get_credentials_config()


@app.post("/api/config/credentials")
async def update_credentials(request: Request, _=Depends(verify_agent_token)):
    body = await request.json()
    for k, v in body.items():
        # 我们依然可以在最外面简单过滤控制字符
        body[k] = str(v).replace('\n', '').replace('\r', '').replace('\x00', '')
    operator = request.client.host if request.client else "admin"
    update_credentials_config(body, operator=operator)
    return {"status": "ok"}



# ---- Webhook ----

@app.post("/webhook")
async def webhook_trigger(request: Request, background_tasks: BackgroundTasks):
    """GitHub Actions / 外部 Webhook 触发接口"""
    sig = request.headers.get("X-Hub-Signature-256", "")
    body = await request.body()

    if WEBHOOK_SECRET:
        if not sig:
            raise HTTPException(status_code=401, detail="Missing X-Hub-Signature-256 header")
        expected = "sha256=" + hmac.new(
            key=WEBHOOK_SECRET.encode("utf-8"),
            msg=body,
            digestmod=hashlib.sha256
        ).hexdigest()
        if not hmac.compare_digest(sig, expected):
            raise HTTPException(status_code=401, detail="Invalid webhook signature")
    # WEBHOOK_SECRET 未配置时跳过校验（兼容本地开发）
    body_json = {}
    try:
        body_json = await request.json()
    except Exception:
        pass
    action = body_json.get("action", "run")
    dry_run = action == "dry-run"
    logging.info(f"收到 Webhook 触发信号，action={action}, dry_run={dry_run}")
    
    run_id = _now_run_id()
    context = registry.try_acquire_run(run_id)
    if not context:
        return JSONResponse(status_code=409, content={"status": "skipped"})
        
    sync_task_to_db(context)
    background_tasks.add_task(run_workflow, dry_run=dry_run, already_marked_running=True, run_id=run_id)
    return {"status": "triggered", "dry_run": dry_run, "run_id": run_id}


class SkillLoader:
    """
    可插拔 Skill 加载器。
    读取 SKILL_DIR 下的 SKILL.md，并递归加载其文件导航表中列出的所有 references .md 文件，
    拼装成完整的 system prompt bundle。
    """
    def __init__(self):
        # SKILL_DIR 直接指向包含 SKILL.md 的 skill 文件夹，默认为空（强制用户通过 .env 配置）
        self.skill_dir = os.getenv("SKILL_DIR", "").strip()
        if self.skill_dir:
            self.skill_dir = os.path.normpath(self.skill_dir)
        self._bundle: str = ""

    def load(self) -> str:
        """加载并返回完整的 skill system prompt bundle。"""
        if self._bundle:
            return self._bundle

        if not self.skill_dir:
            raise FileNotFoundError(
                "SKILL_DIR 未配置。请在 .env 文件中设置 SKILL_DIR=<skill文件夹完整路径>\n"
                "示例：SKILL_DIR=C:/Users/Zenith/Desktop/my_skill/"
            )

        skill_md_path = os.path.join(self.skill_dir, "SKILL.md")
        if not os.path.exists(skill_md_path):
            raise FileNotFoundError(
                f"SKILL.md 不存在于: {skill_md_path}\n"
                f"请确认 SKILL_DIR 指向正确的 skill 文件夹（该文件夹内需包含 SKILL.md）"
            )
                
        with open(skill_md_path, "r", encoding="utf-8") as f:
            skill_content = f.read()
                
        parts = [f"# === SKILL MAIN (SKILL.md) ===\n\n{skill_content}"]
                
        # 解析文件导航表中列出的 references 文件路径（匹配 `references/...` 格式）
        import re
        ref_paths = re.findall(r'`(references/[^`]+\.md)`', skill_content)
                
        seen = set()
        for rel_path in ref_paths:
            if rel_path in seen:
                continue
            seen.add(rel_path)
            abs_path = os.path.join(self.skill_dir, rel_path)
            if os.path.exists(abs_path):
                with open(abs_path, "r", encoding="utf-8") as f:
                    ref_content = f.read()
                parts.append(f"# === SKILL REFERENCE ({rel_path}) ===\n\n{ref_content}")
            else:
                logging.warning(f"SkillLoader: reference file not found: {abs_path}")
                
        self._bundle = "\n\n---\n\n".join(parts)
        logging.info(f"SkillLoader: loaded skill from {self.skill_dir}, "
                     f"{len(ref_paths)} reference files, "
                     f"total {len(self._bundle)} chars")
        return self._bundle
        
    def reload(self) -> str:
        """强制重新加载（用于热切换 skill）。"""
        self._bundle = ""
        return self.load()
        
    def set_dir(self, new_dir: str) -> str:
        """切换 skill 目录并立即重新加载。
        会验证新目录包含 SKILL.md，通过后才更新 self.skill_dir 并清空缓存。
        """
        new_dir = os.path.normpath(new_dir.strip())
        skill_md = os.path.join(new_dir, "SKILL.md")
        if not os.path.exists(skill_md):
            raise FileNotFoundError(
                f"SKILL.md 不存在于: {skill_md}\n"
                f"请选择包含 SKILL.md 的 skill 文件夹"
            )
        self.skill_dir = new_dir
        self._bundle = ""
        return self.load()
        
    def get_skill_name(self) -> str:
        """从 SKILL.md frontmatter 提取 skill name。"""
        try:
            bundle = self.load()
            match = re.search(r'^name:\s*(.+)$', bundle, re.MULTILINE)
            return match.group(1).strip() if match else os.path.basename(self.skill_dir)
        except Exception:
            return os.path.basename(self.skill_dir)

# 全局 skill loader 实例
_skill_loader = SkillLoader()


@app.post("/skill/compose")
async def skill_compose(request: Request, _=Depends(verify_agent_token)):
    """
    激活 Skill 框架，将一个或多个 URL 的内容转写为推文稿。
    Request body: {
        "urls": ["https://...", ...],   # 一个或多个已爬取的 URL
        "style_hint": "推文"             # 可选，输出风格提示（默认"推文"）
    }
    Returns: { "draft": "...", "skill_name": "...", "sources": [...] }
    """
    body = await request.json()
    urls = body.get("urls", [])
    style_hint = body.get("style_hint", "推文")
    
    if not urls:
        raise HTTPException(status_code=400, detail="urls 不能为空")
        
    # 加载 skill bundle 作为 system prompt
    try:
        system_prompt = _skill_loader.load()
    except FileNotFoundError as e:
        raise HTTPException(status_code=500, detail=f"Skill 加载失败: {e}")
        
    # 抓取每个 URL 的正文
    scraper = ScraperService()
    source_contents = []
    loop = asyncio.get_event_loop()
    
    for url in urls[:5]:  # 最多处理 5 个 URL，避免 token 爆炸
        try:
            body_text = await loop.run_in_executor(
                None, lambda u=url: scraper.extract_body_text(u)
            )
            source_contents.append({
                "url": url,
                "content": body_text[:3000] if body_text else "(正文抓取失败)"
            })
        except Exception as e:
            logging.warning(f"skill_compose: failed to fetch {url}: {e}")
            source_contents.append({"url": url, "content": "(正文抓取失败)"})
            
    # 构建 user prompt，触发 skill 的完整五步工作流
    sources_text = "\n\n".join([
        f"【来源 {i+1}】{s['url']}\n{s['content']}"
        for i, s in enumerate(source_contents)
    ])
    
    user_prompt = f"""特色写作
以下是需要改写的资讯内容，请激活完整五步工作流（事件还原→分量判断→切入角度→执行写作→自检），输出一篇适合{style_hint}传播的稿子。
{sources_text}
输出要求：- 直接输出正文，不加"以下是..."- 字数控制在 300-600 字- 适合微信公众号/微博等中文社交媒体传播"""

    # 调用 LLM（使用核心路由层）
    try:
        from core.llm_router import call_llm
        token_usage = {}
        draft = call_llm(
            system_prompt=system_prompt,
            user_content=user_prompt,
            temperature=0.85,
            usage_dict=token_usage
        )
    except Exception as e:
        logging.exception("skill_compose: LLM call failed")
        raise HTTPException(status_code=500, detail=f"LLM 调用失败: {e}")

    return {
        "draft": draft,
        "skill_name": _skill_loader.get_skill_name(),
        "sources": [s["url"] for s in source_contents],
        "token_usage": token_usage,
    }


@app.get("/skill/info")
async def skill_info():
    """返回当前已加载 skill 的基本信息。"""
    skill_dir_env = os.getenv("SKILL_DIR", "").strip()
    try:
        bundle = _skill_loader.load()
        return {
            "skill_dir": _skill_loader.skill_dir,
            "skill_dir_env": skill_dir_env,
            "skill_name": _skill_loader.get_skill_name(),
            "bundle_chars": len(bundle),
            "loaded": True,
        }
    except FileNotFoundError as e:
        return {
            "loaded": False,
            "skill_dir_env": skill_dir_env,
            "error": str(e),
        }
    except Exception as e:
        return {
            "loaded": False,
            "skill_dir_env": skill_dir_env,
            "error": str(e),
        }


@app.post("/skill/reload")
async def skill_reload(_=Depends(verify_agent_token)):
    """热重载 skill（换了 skill 文件后不需要重启服务）。"""
    try:
        bundle = _skill_loader.reload()
        return {
                "status": "ok",
            "skill_name": _skill_loader.get_skill_name(),
            "bundle_chars": len(bundle),
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/skill/set-dir")
async def skill_set_dir(request: Request, _=Depends(verify_agent_token)):
    """切换 skill 目录：验证路径 → 写入 .env → 热重载 bundle。
    Request body: { "skill_dir": "/绝对/路径/到/skill文件夹" }
    Returns: { "status": "ok", "skill_name": "...", "skill_dir": "...", "bundle_chars": N }
    """
    body = await request.json()
    new_dir = body.get("skill_dir", "").strip()
    
    if not new_dir:
        raise HTTPException(status_code=400, detail="skill_dir 不能为空")
    
    # 1. 验证路径 + 热切换运行时
    try:
        bundle = _skill_loader.set_dir(new_dir)
    except FileNotFoundError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Skill 加载失败: {e}")
    
    # 2. 持久化写入 .env（原子操作，与项目现有 _write_env_file 保持一致）
    try:
        env_file = os.path.join(BASE_DIR, ".env")
        
        # 读取现有 .env
        env_lines = []
        if os.path.exists(env_file):
            with open(env_file, "r", encoding="utf-8") as f:
                env_lines = f.readlines()
        
        # 替换或追加 SKILL_DIR
        skill_dir_line = f"SKILL_DIR={_sanitize_env_value(new_dir)}\n"
        found = False
        for i, line in enumerate(env_lines):
            if line.startswith("SKILL_DIR=") or line.startswith("# SKILL_DIR"):
                env_lines[i] = skill_dir_line
                found = True
                break
        if not found:
            env_lines.append(skill_dir_line)
        
        # 原子写入
        tmp_file = env_file + ".tmp"
        with open(tmp_file, "w", encoding="utf-8") as f:
            f.writelines(env_lines)
        os.replace(tmp_file, env_file)
        
        logging.info(f"skill/set-dir: SKILL_DIR written to .env -> {new_dir}")
    except Exception as e:
        logging.warning(f"skill/set-dir: failed to write .env: {e}")
        # 写 .env 失败不影响本次运行时切换，仅警告
    
    return {
        "status": "ok",
        "skill_name": _skill_loader.get_skill_name(),
        "skill_dir": _skill_loader.skill_dir,
        "bundle_chars": len(bundle),
        "loaded": True,
    }


AIGC_KILLER_SYSTEM_PROMPT = """你是一名专业的内容改写专家，擅长将AI生成的文本改写为更具人类写作特征的内容。
请对输入文本执行以下7大改写技法：

1. 句式重构（Burstiness）：合并短句与长句交替，使用语态转换，打破句式规整性
2. 破解模板：删除「首先/其次/最后」「总的来说」「综上所述」等AI模板句式，替换为自然转折
3. 添加主语：为无主句补充真实的行为主体，避免AI常见的被动无主写法
4. 概念具象：将抽象表述转为具体数据、案例或场景描述，增加细节密度
5. 论证补全：将线性单维论证改写为多维证据+对比视角
6. 困惑度提升：使用非常规但准确的表达，避免过于「标准」的词汇选择
7. 风格断裂：段落间适当切换表达风格，打破全文风格一致性

改写要求：
- 保持原文核心信息 and 事实不变
- 保持原文语言（中文→中文，英文→英文）
- 不要解释改写过程，直接输出改写后的全文
- 输出长度应与原文相近
"""


async def _step1_aigc_killer(text: str) -> str:
    """Step 1: AIGC-Killer-Pro 改写 — 强制使用小米大模型 API"""
    try:
        import openai
        # ★ 强制只读小米配置，彻底移除 OPENAI_* fallback
        api_key  = get_settings().xiaomi_api_key or os.getenv("XIAOMI_API_KEY", "")
        base_url = get_settings().xiaomi_api_base or os.getenv(
                       "XIAOMI_API_BASE", "https://token-plan-cn.xiaomimimo.com/v1")
        model    = get_settings().xiaomi_model or os.getenv("XIAOMI_MODEL", "MiMo-VL-7B-RL")

        if not api_key:
            raise RuntimeError("XIAOMI_API_KEY 未配置，请在系统设置中填写")

        client = openai.OpenAI(api_key=api_key, base_url=base_url)
        content = call_llm_with_backoff(
            client,
            model=model,
            messages=[
                {"role": "system", "content": AIGC_KILLER_SYSTEM_PROMPT},
                {"role": "user",   "content": f"请对以下文本进行去AIGC改写：\n\n{text}"},
            ],
            temperature=0.8,
            max_tokens=4096,
        )
        return content.strip()
    except Exception as e:
        logging.error(f"AIGC-Killer Step1 failed: {e}")
        raise RuntimeError(f"Step1 AIGC-Killer 改写失败: {e}")


async def _step2_humanize(text: str) -> str:
    """Step 2: Humanize-Text 翻译链 — 强制使用小米 API，用小米做中英桥接"""
    try:
        lib_path = os.path.join(BASE_DIR, "humanize_text_lib")
        if lib_path not in sys.path:
            sys.path.insert(0, lib_path)

        from src.standard.pipeline import run_standard_pipeline
        import asyncio

        # ★ 强制使用小米 API，移除 DEEPSEEK_* / OPENAI_* fallback
        api_key  = get_settings().xiaomi_api_key or os.getenv("XIAOMI_API_KEY", "")
        base_url = get_settings().xiaomi_api_base or os.getenv(
                       "XIAOMI_API_BASE", "https://token-plan-cn.xiaomimimo.com/v1")
        model    = get_settings().xiaomi_model or os.getenv("XIAOMI_MODEL", "MiMo-VL-7B-RL")

        if not api_key:
            raise RuntimeError("XIAOMI_API_KEY 未配置，请在系统设置中填写")

        config = {
            "llm": {
                "provider":     "openai_compatible",
                "model":        model,
                "base_url":     base_url,
                "temperature":  1.3,
                "display_name": "Xiaomi MiMo",
            },
            "api_keys": {
                "llm_api_key":      api_key,
                "niutrans_api_key": os.getenv("NIUTRANS_API_KEY", ""),
            },
            "pipeline": {"intermediate_lang": "fi"},
        }

        # ★ 中文桥接：用小米 API 翻译替代 GoogleTranslator，避免国内网络超时
        chinese_ratio = sum(1 for c in text if '\u4e00' <= c <= '\u9fff') / max(len(text), 1)
        client = __import__("openai").OpenAI(api_key=api_key, base_url=base_url)

        if chinese_ratio > 0.1:
            # zh → en（用小米翻译）
            en_text = call_llm_with_backoff(
                client,
                model=model,
                messages=[
                    {"role": "system", "content": "你是专业翻译，将中文原文翻译为流畅自然的英文，只输出译文，不加解释。"},
                    {"role": "user",   "content": text},
                ],
                temperature=0.3, max_tokens=4096,
            ).strip()

            result_dict = await asyncio.wait_for(
                asyncio.to_thread(run_standard_pipeline, en_text, config, "en"),
                timeout=120.0
            )

            # en → zh（用小米翻译）
            final = call_llm_with_backoff(
                client,
                model=model,
                messages=[
                    {"role": "system", "content": "你是专业翻译，将英文原文翻译为流畅自然的中文，只输出译文，不加解释。"},
                    {"role": "user",   "content": result_dict["result"]},
                ],
                temperature=0.3, max_tokens=4096,
            ).strip()
        else:
            result_dict = await asyncio.wait_for(
                asyncio.to_thread(run_standard_pipeline, text, config, "en"),
                timeout=120.0
            )
            final = result_dict["result"]

        return final
    except asyncio.TimeoutError:
        raise RuntimeError("Step2 Humanize-Text 处理超时（超过120秒），请稍后重试")
    except ImportError as e:
        raise RuntimeError(f"Step2 依赖未安装: {e}")
    except Exception as e:
        logging.error(f"Humanize-Text Step2 failed: {e}")
        raise RuntimeError(f"Step2 Humanize-Text 处理失败: {e}")

def _extract_text_from_file(file_bytes: bytes, filename: str) -> str:
    suffix = Path(filename).suffix.lower()
    if suffix == ".txt":
        return file_bytes.decode("utf-8", errors="replace")
    elif suffix == ".docx":
        import io
        from docx import Document
        doc = Document(io.BytesIO(file_bytes))
        return "\n".join(p.text for p in doc.paragraphs if p.text.strip())
    elif suffix == ".md":
        return file_bytes.decode("utf-8", errors="replace")
    elif suffix == ".pdf":
        try:
            import pdfplumber, io
            with pdfplumber.open(io.BytesIO(file_bytes)) as pdf:
                return "\n".join(p.extract_text() or "" for p in pdf.pages)
        except ImportError:
            raise ValueError("PDF 支持需要: pip install pdfplumber")
    else:
        raise ValueError(f"不支持的格式: {suffix}，请上传 .txt / .docx / .md / .pdf")




def retry_failed_notifications_job() -> None:
    """每小时运行的死信队列重试任务"""
    logging.info("开始执行推送失败通知的重试任务")
    from db import get_db, FailedNotification
    from ai_news_bot import NotificationService
    
    with get_db() as db:
        failed_items = db.query(FailedNotification).all()
        if not failed_items:
            logging.info("未发现失败的推送通知")
            return
            
        # Group items by run_id
        from collections import defaultdict
        groups = defaultdict(list)
        for item in failed_items:
            groups[item.run_id].append(item)
            
        for run_id, items in groups.items():
            logging.info(f"重新推送批次 [{run_id}]，共 {len(items)} 篇文章")
            
            # Reconstruct articles list
            articles = []
            for item in items:
                articles.append({
                    "title": item.title,
                    "link": item.url,
                    "tier": item.tier,
                    "source": item.source,
                    "body_text": item.body_text or "",
                    "summary": item.summary or ""
                })
                
            try:
                from ai_news_bot import AIService
                ai = AIService()
                final_report = ai.deconstruct_stage2(articles)
                
                success = NotificationService.send_to_channels(final_report, title=f"AI 行业情报 (补发 [{run_id}])")
                
                if success:
                    logging.info(f"批次 [{run_id}] 补发成功，清理死信队列")
                    for item in items:
                        db.delete(item)
                    db.commit()
                else:
                    logging.warning(f"批次 [{run_id}] 补发失败，增加重试计数")
                    for item in items:
                        item.retry_count += 1
                        if item.retry_count >= 24:
                            logging.error(f"文章 [{item.title}] 达到最大重试次数 (24)，从死信队列中移除")
                            db.delete(item)
                    db.commit()
            except Exception as ex:
                logging.exception(f"重试推送批次 [{run_id}] 时发生异常: {ex}")


def configure_scheduler() -> None:
    cfg = _load_scheduler_config()
    
    try:
        scheduler.remove_job('main_workflow', jobstore='default')
    except Exception:
        pass

    for job in scheduler.get_jobs():
        if job.id.startswith("news_bot_abs_"):
            try:
                scheduler.remove_job(job.id)
            except Exception:
                pass

    if not cfg.get("enabled", False):
        logging.info("调度器已禁用 (enabled=False)，只移除旧 job")
    else:
        mode = cfg.get("mode", "absolute")
        if mode == "relative":
            interval_sec = cfg.get("interval_seconds", 7200)
            try:
                scheduler.add_job(
                    _scheduled_job_worker,
                    "interval",
                    seconds=interval_sec,
                    id="main_workflow",
                    name="Main Workflow Relative Schedule",
                    replace_existing=True,
                )
                logging.info(f"已注册相对调度任务 main_workflow (间隔 {interval_sec} 秒)")
            except Exception as e:
                logging.error(f"注册相对调度任务失败: {e}")
        else:
            times = cfg.get("absolute_times") or cfg.get("times") or ["08:00", "20:00"]
            hours = []
            minutes = []
            for t in times:
                try:
                    parts = str(t).strip().split(":")
                    if len(parts) == 2:
                        hours.append(str(int(parts[0])))
                        minutes.append(str(int(parts[1])))
                except Exception:
                    pass
            if not hours:
                hours = ["8", "20"]
                minutes = ["0"]

            hour_str = ",".join(sorted(list(set(hours)), key=lambda x: int(x)))
            min_str = ",".join(sorted(list(set(minutes)), key=lambda x: int(x)))

            try:
                scheduler.add_job(
                    _scheduled_job_worker,
                    CronTrigger(hour=hour_str, minute=min_str, timezone="Asia/Shanghai"),
                    id="main_workflow",
                    name=f"Main Workflow Absolute Schedule ({hour_str}:{min_str})",
                    replace_existing=True,
                )
                logging.info(f"已注册绝对调度任务 main_workflow (hour={hour_str}, minute={min_str})")
            except Exception as e:
                logging.error(f"注册绝对调度任务失败: {e}")

    try:
        scheduler.add_job(
            retry_failed_notifications_job,
            "interval",
            hours=1,
            id="retry_failed_notifications",
            name="Retry failed notifications hourly",
            replace_existing=True,
        )
        logging.info("Registered hourly retry job for failed notifications")
    except Exception as e:
        logging.error(f"Failed to register hourly retry job: {e}")


# ---- UPGRADE-03: 持久化记忆（跨会话文章偏好学习）----
@app.post("/api/feedback")
async def article_feedback(
    article_title: str,
    action: str,
    user_id: str = "default_user",
    _=Depends(verify_agent_token),
):
    """接收 Dashboard 前端的文章反馈（liked / skipped / saved），写入持久化记忆系统。
    下次推送时 Agent 会参考该用户的历史偏好在 Stage 1 做个性化筛选。
    记忆系统不可用时自动降级，不影响接口可用性。"""
    from core.memory_service import remember_preference

    action_norm = (action or "").strip().lower()
    if action_norm not in ("liked", "skipped", "saved"):
        raise HTTPException(
            status_code=400,
            detail="action 非法，必须为 liked / skipped / saved 之一",
        )
    title = (article_title or "").strip()
    if not title:
        raise HTTPException(status_code=400, detail="article_title 不能为空")

    ok = remember_preference(user_id or "default_user", title, action_norm)
    return {
        "status": "ok" if ok else "degraded",
        "action": action_norm,
        "article_title": title,
        "message": "已记录偏好" if ok else "记忆系统不可用，已降级跳过",
    }


if __name__ == "__main__":
    setup_logging()
    if not scheduler.running:
        scheduler.start()
        logging.info("APScheduler started")
    configure_scheduler()

    if "--run-now" in sys.argv:
        logging.info("--run-now detected, running workflow immediately")
        manual_result = run_workflow(dry_run=False)
        logging.info(f"Manual run finished with status: {manual_result['status']}")

    port = int(os.getenv("AGENT_PORT", "8765"))
    logging.info(f"FastAPI service starting on port {port}")
    uvicorn.run(app, host="0.0.0.0", port=port, log_level="warning")
