import os
import sys
import json
import hmac
import time
import logging
import secrets
import string
import socket
from collections import defaultdict
from urllib.parse import urlparse
from datetime import datetime, timezone, timedelta
from contextlib import asynccontextmanager
from fastapi import FastAPI, BackgroundTasks, HTTPException, Body, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, RedirectResponse
from dotenv import load_dotenv
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.interval import IntervalTrigger

import config
import database
import scraper
import ai_filter
import push
import feed_discovery as fd

# PyInstaller 打包后指向 exe 所在目录，开发时指向源码目录
if getattr(sys, 'frozen', False):
    BASE_DIR = os.path.dirname(sys.executable)
else:
    BASE_DIR = os.path.dirname(os.path.abspath(__file__))

# 首次运行：.env 不存在则从 .env.example 自动复制（买家无需手动 copy）
_env_path = os.path.join(BASE_DIR, ".env")
if not os.path.exists(_env_path):
    _example_path = os.path.join(BASE_DIR, ".env.example")
    if os.path.exists(_example_path):
        import shutil
        shutil.copy2(_example_path, _env_path)
        print("[首次运行] 已从 .env.example 自动创建 .env，请在控制台「系统设置」中填写 API Key")
    else:
        open(_env_path, "w", encoding="utf-8").close()
        print("[首次运行] 已创建空 .env，请在控制台「系统设置」中填写 API Key")

load_dotenv(_env_path)

# 配置文件日志写入 logs/agent.log (Bug 5 要求)
logs_dir = os.path.join(BASE_DIR, "logs")
os.makedirs(logs_dir, exist_ok=True)
log_file_path = os.path.join(logs_dir, "agent.log")

file_handler = logging.FileHandler(log_file_path, encoding="utf-8")
file_handler.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s"))

root_logger = logging.getLogger()
root_logger.setLevel(logging.INFO)
# 必须精确匹配 agent.log 的 FileHandler，不能仅检查 isinstance(FileHandler)
# 因为 main.py 可能已添加了 uvicorn.log 的 FileHandler，不能因此跳过 agent.log
if not any(isinstance(h, logging.FileHandler) and getattr(h, 'baseFilename', '').endswith('agent.log') for h in root_logger.handlers):
    root_logger.addHandler(file_handler)

logger = logging.getLogger("app")

# ══════════════════════════════════════════════════════════
#  全局调度器 & 运行锁
# ══════════════════════════════════════════════════════════
scheduler = AsyncIOScheduler(timezone="Asia/Shanghai")
SCHEDULER_CONFIG_FILE = os.path.join(BASE_DIR, "scheduler_config.json")

# 全局取消运行集合
CANCELLED_RUNS = set()

# 互斥锁：同一时刻只允许一个 pipeline 在跑
_pipeline_running = False


def _load_scheduler_config() -> dict:
    """从 JSON 文件读取调度配置"""
    if os.path.exists(SCHEDULER_CONFIG_FILE):
        try:
            with open(SCHEDULER_CONFIG_FILE, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass
    return {"mode": "absolute", "absolute_times": [], "interval_seconds": 7200, "enabled": False}


def _save_scheduler_config(cfg: dict):
    """持久化调度配置"""
    with open(SCHEDULER_CONFIG_FILE, "w", encoding="utf-8") as f:
        json.dump(cfg, f, ensure_ascii=False, indent=2)


def _rebuild_scheduler_jobs(cfg: dict):
    """根据配置重建 APScheduler job（先清后加）"""
    # 移除旧 job
    for job in scheduler.get_jobs():
        if job.id.startswith("auto_run_"):
            scheduler.remove_job(job.id)

    if not cfg.get("enabled"):
        return

    mode = cfg.get("mode", "absolute")
    if mode == "absolute":
        times = cfg.get("absolute_times", [])
        for idx, t in enumerate(times):
            parts = t.strip().split(":")
            if len(parts) != 2:
                continue
            hour, minute = int(parts[0]), int(parts[1])
            scheduler.add_job(
                _scheduled_run,
                CronTrigger(hour=hour, minute=minute, timezone="Asia/Shanghai"),
                id=f"auto_run_cron_{idx}",
                replace_existing=True,
                name=f"自动调度 {t}",
            )
            logger.info(f"调度器：已注册 CronTrigger 每日 {t}")
    else:
        seconds = cfg.get("interval_seconds", 7200)
        scheduler.add_job(
            _scheduled_run,
            IntervalTrigger(seconds=seconds, timezone="Asia/Shanghai"),
            id="auto_run_interval",
            replace_existing=True,
            name=f"自动调度 间隔{seconds}秒",
        )
        logger.info(f"调度器：已注册 IntervalTrigger 每 {seconds} 秒")


async def _scheduled_run():
    """调度器触发的 pipeline 执行"""
    global _pipeline_running
    if _pipeline_running:
        logger.warning("调度器：上一轮尚未结束，本轮跳过")
        return
    run_id = f"run_{datetime.now().strftime('%Y%m%d_%H%M%S')}_auto"
    feeds = config.get_feeds()
    enabled_feeds = [f for f in feeds if f.get("enabled", True) is not False]
    database.create_run(run_id, len(enabled_feeds), model=config.get_llm_config().get("model", ""))
    logger.info(f"调度器：自动触发 {run_id}")
    await run_pipeline_task(run_id, enabled_feeds)


def _fix_zombie_runs():
    """启动时自动修复「running」状态的僵尸 run → 标记为 failed"""
    try:
        with database.get_db() as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT id FROM runs WHERE status = 'running'")
            rows = cursor.fetchall()
            if rows:
                ids = [r["id"] for r in rows]
                placeholders = ",".join("?" for _ in ids)
                cursor.execute(
                    f"UPDATE runs SET status = 'failed' WHERE id IN ({placeholders})",
                    ids,
                )
                conn.commit()
                logger.info(f"启动修复：{len(ids)} 个僵尸 run 已标记为 failed: {ids}")
    except Exception as e:
        logger.warning(f"启动修复僵尸 run 时出错: {e}")


@asynccontextmanager
async def lifespan(app):
    """FastAPI 生命周期：初始化数据库 → 启动调度器 → 修复僵尸 → 关闭时清理"""
    database.init_db()
    logger.info("Database initialized successfully.")
    _fix_zombie_runs()
    cfg = _load_scheduler_config()
    _rebuild_scheduler_jobs(cfg)
    if not scheduler.running:
        scheduler.start()
        logger.info("调度器已启动")
    yield
    if scheduler.running:
        scheduler.shutdown(wait=False)
        logger.info("调度器已关闭")


app = FastAPI(title="AI News Bot Backend", lifespan=lifespan)

# 仅允许本机来源跨域，避免外部站点携带凭证调用本地服务
app.add_middleware(
    CORSMiddleware,
    allow_origin_regex=r"^https?://(127\.0\.0\.1|localhost|\[::1\])(:\d+)?$",
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# ══════════════════════════════════════════════════════════
#  认证辅助函数 & 速率限制
# ══════════════════════════════════════════════════════════

SESSION_TTL_DAYS = 7
_AUTH_FAIL_WINDOW_SEC = 300
_AUTH_FAIL_MAX_ATTEMPTS = 15
_auth_failures: dict[str, list[float]] = defaultdict(list)


def _client_key(request: Request, scope: str) -> str:
    host = request.client.host if request.client else "unknown"
    return f"{scope}:{host}"


def _check_rate_limit(key: str) -> None:
    now = time.monotonic()
    recent = [ts for ts in _auth_failures[key] if now - ts < _AUTH_FAIL_WINDOW_SEC]
    _auth_failures[key] = recent
    if len(recent) >= _AUTH_FAIL_MAX_ATTEMPTS:
        raise HTTPException(status_code=429, detail="尝试次数过多，请 5 分钟后再试")


def _record_auth_failure(key: str) -> None:
    _auth_failures[key].append(time.monotonic())


def _clear_auth_failures(key: str) -> None:
    _auth_failures.pop(key, None)


def _get_master_key() -> str:
    """从环境变量读取 MASTER_KEY"""
    return os.environ.get("MASTER_KEY", "")


def _verify_master_key(provided: str) -> bool:
    """使用常量时间比对校验 MASTER_KEY"""
    configured = _get_master_key()
    if not configured or not provided:
        return False
    return hmac.compare_digest(provided.encode("utf-8"), configured.encode("utf-8"))


def _extract_master_key(request: Request, body: dict | None = None) -> str:
    header_key = request.headers.get("x-master-key", "")
    if header_key:
        return header_key
    if isinstance(body, dict):
        return str(body.get("master_key", "") or "")
    return ""


def _generate_session_token(username: str) -> str:
    """生成 session token 并存储到 settings 表"""
    token = secrets.token_hex(32)
    created = datetime.now(timezone.utc).isoformat()
    database.set_setting(f"session_{token}", f"{username}|{created}")
    return token


def _verify_session_token(token: str) -> str | None:
    """验证 token 有效性，返回 username 或 None"""
    if not token:
        return None
    value = database.get_setting(f"session_{token}", "")
    if not value:
        return None
    parts = value.split("|", 1)
    if len(parts) != 2:
        return None
    username, created_str = parts
    try:
        created_time = datetime.fromisoformat(created_str)
        if created_time.tzinfo is None:
            created_time = created_time.replace(tzinfo=timezone.utc)
        if datetime.now(timezone.utc) - created_time > timedelta(days=SESSION_TTL_DAYS):
            # Token 已过期，清理
            database.set_setting(f"session_{token}", "")
            return None
    except Exception:
        return None
    return username


def _generate_activation_code() -> str:
    """生成格式 ZENITH-XXXX-XXXX 的激活码（使用密码学安全随机源）"""
    chars = string.ascii_uppercase + string.digits
    part1 = ''.join(secrets.choice(chars) for _ in range(4))
    part2 = ''.join(secrets.choice(chars) for _ in range(4))
    return f"ZENITH-{part1}-{part2}"


# ══════════════════════════════════════════════════════════
#  全局鉴权中间件
# ══════════════════════════════════════════════════════════

# 白名单路径前缀（无需 Token）
_AUTH_WHITELIST = [
    "/login.html",
    "/vendor/",
    "/photo/",
    "/api/auth/",
    "/api/admin/",
    "/docs",
    "/openapi.json",
    "/redoc",
    "/favicon.ico",
]


@app.middleware("http")
async def auth_middleware(request: Request, call_next):
    """全局认证中间件：拦截未登录请求"""
    path = request.url.path

    # 白名单放行
    for wp in _AUTH_WHITELIST:
        if path.startswith(wp):
            return await call_next(request)

    # 页面请求（/ 或 /dashboard.html）：检查 Cookie 或 header
    if path in ("/", "/dashboard.html"):
        # 优先从 Authorization header 取 token
        token = None
        auth_header = request.headers.get("authorization", "")
        if auth_header.startswith("Bearer "):
            token = auth_header[7:]
        # 其次从 Cookie 取
        if not token:
            token = request.cookies.get("auth_token", "")
        username = _verify_session_token(token)
        if not username:
            return RedirectResponse(url="/login.html", status_code=302)
        return await call_next(request)

    # API 接口：检查 Authorization header
    # 包括 /api/* 和其他后端接口路由
    _PROTECTED_PREFIXES = ("/api/", "/status", "/history", "/feeds", "/config/", "/dedup", "/skill/", "/logs", "/token-stats", "/run")
    is_api = any(path.startswith(p) for p in _PROTECTED_PREFIXES)
    if is_api:
        auth_header = request.headers.get("authorization", "")
        token = ""
        if auth_header.startswith("Bearer "):
            token = auth_header[7:]
        username = _verify_session_token(token)
        if not username:
            return JSONResponse(
                status_code=401,
                content={"ok": False, "error": "未登录或 Token 已过期"}
            )
        return await call_next(request)

    # 其他路径（静态资源等）放行
    return await call_next(request)


# ----------------- 任务 1-1：全局异常捕获 -----------------
@app.exception_handler(Exception)
async def global_exception_handler(request, exc):
    logger.error(f"全局未捕获异常: {exc}", exc_info=True)
    return JSONResponse(
        status_code=500,
        content={"ok": False, "error": str(exc)}
    )


@app.exception_handler(HTTPException)
async def http_exception_handler(request, exc):
    return JSONResponse(
        status_code=exc.status_code,
        content={"ok": False, "error": exc.detail}
    )


def mask_secret(val: str) -> str:
    """脱敏字符串（保留前4位，后面替换为 ****）"""
    if not val or not isinstance(val, str):
        return ""
    if len(val) <= 4:
        return "****"
    return val[:4] + "****"


@app.get("/login.html")
def login_page():
    """返回 login.html 登录页面"""
    login_path = os.path.join(BASE_DIR, "login.html")
    if os.path.exists(login_path):
        return FileResponse(login_path)
    return JSONResponse(status_code=404, content={"ok": False, "error": "login.html not found"})


@app.get("/vendor/{filepath:path}")
def serve_vendor(filepath: str):
    """提供 vendor 目录下的本地化前端依赖（marked.js / lucide 等）"""
    file_path = os.path.join(BASE_DIR, "vendor", filepath)
    if os.path.exists(file_path) and os.path.isfile(file_path):
        return FileResponse(file_path)
    return JSONResponse(status_code=404, content={"ok": False, "error": "File not found"})


@app.get("/photo/{filename}")
def serve_photo(filename: str):
    """提供 photo 目录下的静态图片资源"""
    file_path = os.path.join(BASE_DIR, "photo", filename)
    if os.path.exists(file_path) and os.path.isfile(file_path):
        return FileResponse(file_path)
    return JSONResponse(status_code=404, content={"ok": False, "error": "File not found"})


@app.get("/")
def read_root():
    """返回 dashboard.html 页面内容（中间件已做鉴权）"""
    dashboard_path = os.path.join(BASE_DIR, "dashboard.html")
    if os.path.exists(dashboard_path):
        return FileResponse(dashboard_path)
    return JSONResponse(status_code=404, content={"ok": False, "error": "dashboard.html not found"})


@app.get("/dashboard.html")
def dashboard_page():
    """返回 dashboard.html（中间件已做鉴权）"""
    dashboard_path = os.path.join(BASE_DIR, "dashboard.html")
    if os.path.exists(dashboard_path):
        return FileResponse(dashboard_path)
    return JSONResponse(status_code=404, content={"ok": False, "error": "dashboard.html not found"})


# ══════════════════════════════════════════════════════════
#  认证 API 接口
# ══════════════════════════════════════════════════════════

@app.post("/api/auth/register")
def auth_register(request: Request, body: dict = Body(...)):
    """用户注册：验证激活码 → 检查昵称 → 创建用户 → 返回 token"""
    rl_key = _client_key(request, "register")
    _check_rate_limit(rl_key)

    code = body.get("code", "").strip()
    username = body.get("username", "").strip()
    password = body.get("password", "")

    if not code or not username or not password:
        raise HTTPException(status_code=400, detail="激活码、昵称、密码均不能为空")

    if len(username) < 2 or len(username) > 20:
        raise HTTPException(status_code=400, detail="昵称长度需在 2-20 字符之间")

    if len(password) < 4:
        raise HTTPException(status_code=400, detail="密码长度不能少于 4 位")

    # 检查昵称是否已被占用
    if database.get_user(username):
        raise HTTPException(status_code=400, detail="该昵称已被注册")

    # 验证并使用激活码
    if not database.verify_and_use_code(code, username):
        _record_auth_failure(rl_key)
        raise HTTPException(status_code=400, detail="激活码无效或已被使用")

    # 创建用户
    pwd_hash = database.hash_password(password)
    try:
        database.create_user(username, pwd_hash)
    except Exception as e:
        logger.error(f"创建用户失败: {e}")
        raise HTTPException(status_code=500, detail="创建用户失败")

    _clear_auth_failures(rl_key)
    token = _generate_session_token(username)
    logger.info(f"新用户注册成功: {username}")
    return {"ok": True, "token": token, "username": username}


@app.post("/api/auth/login")
def auth_login(request: Request, body: dict = Body(...)):
    """用户登录：验证密码 → 生成 token"""
    rl_key = _client_key(request, "login")
    _check_rate_limit(rl_key)

    username = body.get("username", "").strip()
    password = body.get("password", "")

    if not username or not password:
        raise HTTPException(status_code=400, detail="昵称和密码不能为空")

    user = database.get_user(username)
    if not user:
        _record_auth_failure(rl_key)
        raise HTTPException(status_code=401, detail="用户不存在")

    ok, needs_upgrade = database.verify_password(password, user["password_hash"])
    if not ok:
        _record_auth_failure(rl_key)
        raise HTTPException(status_code=401, detail="密码错误")

    if needs_upgrade:
        database.update_user_password_hash(username, database.hash_password(password))

    _clear_auth_failures(rl_key)
    token = _generate_session_token(username)
    logger.info(f"用户登录成功: {username}")
    return {"ok": True, "token": token, "username": username}


@app.get("/api/auth/check")
def auth_check(request: Request):
    """验证 token 是否有效"""
    auth_header = request.headers.get("authorization", "")
    token = ""
    if auth_header.startswith("Bearer "):
        token = auth_header[7:]
    username = _verify_session_token(token)
    if not username:
        raise HTTPException(status_code=401, detail="未登录或 Token 已过期")
    return {"ok": True, "username": username}


# ══════════════════════════════════════════════════════════
#  隐藏管理员 API 接口
# ══════════════════════════════════════════════════════════

@app.post("/api/admin/codes/generate")
def admin_generate_codes(request: Request, body: dict = Body(...)):
    """管理员批量生成激活码"""
    rl_key = _client_key(request, "admin")
    _check_rate_limit(rl_key)

    master_key = _extract_master_key(request, body)
    count = body.get("count", 1)

    if not _verify_master_key(master_key):
        _record_auth_failure(rl_key)
        raise HTTPException(status_code=403, detail="管理员密钥错误")
    _clear_auth_failures(rl_key)

    if not isinstance(count, int) or count < 1 or count > 50:
        raise HTTPException(status_code=400, detail="生成数量需在 1-50 之间")

    codes = []
    for _ in range(count):
        code = _generate_activation_code()
        # 确保不重复
        while True:
            try:
                database.create_activation_code(code)
                break
            except Exception:
                code = _generate_activation_code()
        codes.append(code)

    logger.info(f"管理员生成了 {count} 个激活码")
    return {"ok": True, "codes": codes}


@app.post("/api/admin/codes/list")
@app.get("/api/admin/codes/list")
def admin_list_codes(request: Request, body: dict | None = Body(default=None)):
    """管理员查看所有激活码（通过请求头 X-Master-Key 或 POST 请求体校验，避免 URL 泄露密钥）"""
    rl_key = _client_key(request, "admin")
    _check_rate_limit(rl_key)

    master_key = _extract_master_key(request, body)
    if not _verify_master_key(master_key):
        _record_auth_failure(rl_key)
        raise HTTPException(status_code=403, detail="管理员密钥错误")
    _clear_auth_failures(rl_key)

    codes = database.get_all_codes()
    return {"ok": True, "codes": codes}


@app.post("/api/admin/codes/note")
def admin_update_code_note(request: Request, body: dict = Body(...)):
    """管理员更新激活码备注"""
    rl_key = _client_key(request, "admin")
    _check_rate_limit(rl_key)

    master_key = _extract_master_key(request, body)
    code = body.get("code", "").strip()
    note = body.get("note", "").strip()

    if not _verify_master_key(master_key):
        _record_auth_failure(rl_key)
        raise HTTPException(status_code=403, detail="管理员密钥错误")
    _clear_auth_failures(rl_key)

    if not code:
        raise HTTPException(status_code=400, detail="激活码不能为空")

    if len(note) > 200:
        raise HTTPException(status_code=400, detail="备注不能超过 200 字")

    if not database.update_code_note(code, note):
        raise HTTPException(status_code=404, detail="激活码不存在")

    logger.info(f"管理员更新激活码备注: {code} -> {note[:30]}")
    return {"ok": True}


@app.get("/api/status")
@app.get("/status")
def get_status():
    """返回服务状态，包含最后一次运行信息和运行中状态"""
    result = {"status": "ok", "db_ready": True, "is_running": False, "last_run": None}
    try:
        all_runs = database.get_all_runs()
        if all_runs:
            latest = all_runs[0]
            result["last_run"] = {
                "run_id": latest.get("run_id", latest.get("id", "")),
                "status": latest.get("status", ""),
                "raw_count": latest.get("raw_count", 0),
                "fetched_count": latest.get("fetched_count", 0),
                "filtered_count": latest.get("filtered_count", 0),
                "t1_count": latest.get("t1_count", 0),
                "t2_count": latest.get("t2_count", 0),
                "token_used": latest.get("token_used", 0),
            }
            result["is_running"] = latest.get("status") == "running"
    except Exception as e:
        logger.warning(f"获取运行状态失败: {e}")

    # 调度器状态（供前端倒计时同步使用）
    try:
        sched_cfg = _load_scheduler_config()
        result["scheduler_enabled"] = sched_cfg.get("enabled", False)
        next_run_ts = 0
        for job in scheduler.get_jobs():
            if job.id.startswith("auto_run_"):
                next_fire = job.next_run_time
                if next_fire:
                    ts = next_fire.timestamp()
                    if next_run_ts == 0 or ts < next_run_ts:
                        next_run_ts = ts
        result["scheduler_next_run"] = next_run_ts
        result["server_time"] = datetime.now(timezone.utc).timestamp()
    except Exception as e:
        logger.warning(f"获取调度器状态失败: {e}")

    return result


@app.get("/api/stats")
def get_stats():
    """返回聚合统计数据指标 (包含 total_runs, total_articles_pushed, total_tokens_used, last_run_at, last_run_status, last_run_t1, last_run_t2)"""
    return database.get_stats()


@app.get("/api/runs")
@app.get("/history")
def get_runs():
    """返回所有历史运行记录列表（每条含 run_id, created_at, source_count, fetched_count, filtered_count, t1_count, t2_count, token_used, status）"""
    return database.get_all_runs()


@app.get("/api/runs/{run_id}")
def get_run_details(run_id: str):
    """返回某次运行详情 + 该次所有文章"""
    run_info = database.get_run(run_id)
    if not run_info:
        raise HTTPException(status_code=404, detail="Run not found")
    articles = database.get_run_articles(run_id)
    return {"run": run_info, "articles": articles}


@app.get("/api/runs/{run_id}/articles")
def get_run_filtered_articles(run_id: str):
    """返回某次运行筛选后的文章列表（每篇含 id, title, url, published_at, summary, tier, source_name）"""
    run_info = database.get_run(run_id)
    if not run_info:
        raise HTTPException(status_code=404, detail="Run not found")
    return database.get_run_filtered_articles(run_id)


@app.get("/api/dedup")
@app.get("/dedup")
def get_dedup():
    """返回去重库全部内容及统计数据（含 total, t1_count, t2_count, records, list）"""
    dedup_list = database.get_dedup_list()
    t1_count = len([r for r in dedup_list if r.get("tier") == "T1"])
    t2_count = len([r for r in dedup_list if r.get("tier") == "T2"])
    return {
        "total": len(dedup_list),
        "t1_count": t1_count,
        "t2_count": t2_count,
        "records": dedup_list,
        "list": dedup_list
    }


# ----------------- 任务 2-2：新增清空去重库接口 -----------------
@app.post("/api/dedup/clear")
def clear_dedup_route():
    """清空 dedup 表所有记录"""
    cleared_count = database.clear_dedup()
    return {"ok": True, "cleared": cleared_count}


# ---------------- 去重库单条删除 / 清空（DELETE 方法）----------------
@app.delete("/dedup")
@app.delete("/api/dedup")
def delete_dedup_record(url: str = ""):
    """从去重库删除单条记录。url 缺失或不在库中时返回 404"""
    if not url:
        raise HTTPException(status_code=400, detail="url is required")
    removed = database.remove_from_dedup(url)
    if not removed:
        raise HTTPException(status_code=404, detail="record not found in dedup library")
    return {"ok": True, "removed": 1}


@app.delete("/dedup/all")
@app.delete("/api/dedup/all")
def clear_dedup_all_route():
    """清空去重库所有记录"""
    cleared_count = database.clear_dedup()
    return {"ok": True, "cleared": cleared_count}


# ----------------- Bug 5 修复：新增日志读取接口 -----------------
@app.get("/api/logs")
@app.get("/logs")
def get_logs(lines: int = 100, level: str = "all", keyword: str = ""):
    """读取 logs/agent.log 末尾 N 行，支持按 level 和关键词过滤"""
    log_path = os.path.join(BASE_DIR, "logs", "agent.log")
    if not os.path.exists(log_path):
        return {"lines": [], "total": 0, "log_path": log_path, "exists": False}
    
    try:
        with open(log_path, "r", encoding="utf-8", errors="replace") as f:
            all_lines = f.readlines()
    except Exception:
        all_lines = []
    
    tail = all_lines[-lines:] if len(all_lines) > lines else all_lines
    result = []
    for raw in tail:
        raw = raw.rstrip("\n")
        if not raw.strip():
            continue
        upper = raw.upper()
        if "ERROR" in upper or "CRITICAL" in upper:
            line_level = "error"
        elif "WARNING" in upper or "WARN" in upper:
            line_level = "warning"
        else:
            line_level = "info"
        
        if level != "all" and line_level != level.lower():
            continue
        if keyword and keyword.lower() not in raw.lower():
            continue
        
        result.append({"text": raw, "level": line_level})
    
    return {
        "lines": result,
        "total": len(result),
        "log_path": log_path,
        "exists": True
    }


# ----------------- Bug 6 修复：新增 Token 统计接口 -----------------
@app.get("/api/token-stats")
@app.get("/token-stats")
def get_token_stats():
    """返回 Token 消耗统计数据"""
    all_runs = database.get_all_runs()
    run_list = [dict(r) for r in all_runs[:30]]
    extra_tokens = int(database.get_setting("extra_tokens_used", "0") or "0")
    total_tokens = sum((r.get("token_used") or 0) for r in all_runs) + extra_tokens
    avg_tokens = round(total_tokens / len(run_list)) if run_list else 0
    max_tokens = max(((r.get("token_used") or 0) for r in run_list), default=0)
    
    return {
        "total_tokens": total_tokens,
        "avg_tokens_per_run": avg_tokens,
        "max_tokens_single_run": max_tokens,
        "run_count": len(all_runs),
        "history": [
            {
                "run_id": r.get("run_id") or r.get("id", ""),
                "created_at": r.get("created_at", ""),
                "token_used": r.get("token_used") or 0,
                "status": r.get("status", "done"),
                "model": r.get("model", ""),
            }
            for r in run_list
        ]
    }


# ----------------- Bug F 修复：新增系统设置读取与保存接口 -----------------
@app.get("/api/settings")
@app.get("/config/notification")
@app.get("/api/config/credentials")
def get_settings_api(unmask: bool = True):
    """返回系统设置供前端展示（本地工具直接返回完整配置，前端设为 type='password' 隐藏）"""
    channels_file = os.path.join(BASE_DIR, "channels_config.json")
    channels = {}
    if os.path.exists(channels_file):
        try:
            with open(channels_file, "r", encoding="utf-8") as f:
                channels = json.load(f)
        except Exception:
            pass

    llm = config.get_llm_config()
    filter_cfg = config.get_filter_config()
    wx_effective = config.get_wxpusher_config()
    wx_enabled = config.is_wxpusher_enabled()

    app_token = wx_effective.get("app_token", "")
    uid = wx_effective.get("uid", "")
    api_key = llm.get("api_key", "")

    return {
        "wxpusher": {
            "enabled": bool(wx_enabled),
            "app_token": app_token if unmask else mask_secret(app_token),
            "app_token_set": bool(app_token),
            "uid": uid if unmask else mask_secret(uid),
            "uid_set": bool(uid)
        },
        "wx_app_token": app_token if unmask else mask_secret(app_token),
        "wx_uid": uid if unmask else mask_secret(uid),
        "wxpusher_enabled": bool(wx_enabled),
        "llm": {
            "model": llm.get("model", ""),
            "base_url": llm.get("base_url", ""),
            "api_key": api_key if unmask else mask_secret(api_key),
            "api_base": llm.get("base_url", ""),
            "api_key_set": bool(api_key)
        },
        "filter": {
            "time_range_hours": filter_cfg.get("time_range_hours", 48),
            "http_proxy": filter_cfg.get("http_proxy", "")
        }
    }


@app.post("/api/settings/save")
@app.post("/api/config/credentials")
@app.post("/config/notification")
async def save_settings_api(payload: dict = Body(...)):
    """保存系统设置到对应配置文件"""
    body = payload if isinstance(payload, dict) else {}

    channels_file = os.path.join(BASE_DIR, "channels_config.json")
    cfg = {}
    if os.path.exists(channels_file):
        try:
            with open(channels_file, "r", encoding="utf-8") as f:
                cfg = json.load(f)
        except Exception:
            pass

    if "wxpusher" not in cfg or not isinstance(cfg["wxpusher"], dict):
        cfg["wxpusher"] = {"enabled": False, "config": {}}
    if "config" not in cfg["wxpusher"] or not isinstance(cfg["wxpusher"]["config"], dict):
        cfg["wxpusher"]["config"] = {}

    if "wxpusher_enabled" in body:
        cfg["wxpusher"]["enabled"] = bool(body["wxpusher_enabled"])
    elif "wxpusher" in body and isinstance(body["wxpusher"], dict):
        cfg["wxpusher"]["enabled"] = bool(body["wxpusher"].get("enabled", False))

    app_token = body.get("wx_app_token") or (body.get("wxpusher", {}).get("app_token") if isinstance(body.get("wxpusher"), dict) else None)
    uid = body.get("wx_uid") or (body.get("wxpusher", {}).get("uid") if isinstance(body.get("wxpusher"), dict) else None)

    if app_token and "****" not in str(app_token) and str(app_token).strip():
        cfg["wxpusher"]["config"]["app_token"] = str(app_token).strip()
    if uid and "****" not in str(uid) and str(uid).strip():
        cfg["wxpusher"]["config"]["uid"] = str(uid).strip()

    with open(channels_file, "w", encoding="utf-8") as f:
        json.dump(cfg, f, ensure_ascii=False, indent=2)

    # 同步更新 os.environ 和 .env 中的 WXPUSHER_ENABLED，防止 env 旧值覆盖 JSON
    wx_enabled_val = bool(cfg["wxpusher"]["enabled"])
    os.environ["WXPUSHER_ENABLED"] = "true" if wx_enabled_val else "false"

    llm = body.get("llm") if isinstance(body.get("llm"), dict) else {}
    _MISSING = object()  # sentinel：区分"用户未传此字段"与"用户传了空字符串"
    api_key = body.get("xiaomi_api_key", _MISSING)
    if api_key is _MISSING:
        api_key = llm.get("api_key", _MISSING)
    base_url = body.get("api_base", _MISSING)
    if base_url is _MISSING:
        base_url = llm.get("base_url", _MISSING)
    model = llm.get("model", _MISSING)

    # 对字符串做 strip / URL 规范化
    if isinstance(model, str):
        model = model.strip()
    if isinstance(api_key, str):
        api_key = api_key.strip()
    if isinstance(base_url, str):
        base_url = config.normalize_base_url(base_url)

    env_file = os.path.join(BASE_DIR, ".env")
    env_lines = []
    if os.path.exists(env_file):
        with open(env_file, "r", encoding="utf-8") as f:
            env_lines = f.readlines()

    new_lines = []
    model_saved = base_saved = key_saved = False
    for line in env_lines:
        if line.startswith("LLM_MODEL="):
            if model is _MISSING:
                new_lines.append(line)
            else:
                new_lines.append(f"LLM_MODEL={model}\n")
            model_saved = True
        elif line.startswith("LLM_BASE_URL="):
            if base_url is _MISSING:
                new_lines.append(line)
            else:
                new_lines.append(f"LLM_BASE_URL={base_url}\n")
            base_saved = True
        elif line.startswith("LLM_API_KEY="):
            if api_key is _MISSING or (isinstance(api_key, str) and "****" in api_key):
                new_lines.append(line)
            else:
                new_lines.append(f"LLM_API_KEY={api_key}\n")
            key_saved = True
        else:
            new_lines.append(line)

    if new_lines and not new_lines[-1].endswith(("\n", "\r")):
        new_lines[-1] = new_lines[-1] + "\n"

    if model is not _MISSING and not model_saved:
        new_lines.append(f"LLM_MODEL={model}\n")
    if base_url is not _MISSING and not base_saved:
        new_lines.append(f"LLM_BASE_URL={base_url}\n")
    if api_key is not _MISSING and "****" not in str(api_key) and not key_saved:
        new_lines.append(f"LLM_API_KEY={api_key}\n")

    with open(env_file, "w", encoding="utf-8") as f:
        f.writelines(new_lines)

    # 保存后立即热加载 .env 到 os.environ，使后续 get_llm_config() 读到新值
    from dotenv import load_dotenv as _reload_dotenv
    # 清除可能已不在 .env 中的旧 LLM_* 变量，防止 os.environ 残留
    for _k in ("LLM_MODEL", "LLM_BASE_URL", "LLM_API_KEY"):
        os.environ.pop(_k, None)
    # 同步 WXPUSHER_ENABLED 到 .env
    _sync_env_var("WXPUSHER_ENABLED", "true" if wx_enabled_val else "false")
    _reload_dotenv(env_file, override=True, encoding="utf-8")

    proxy_val = body.get("http_proxy") or (body.get("filter", {}).get("http_proxy") if isinstance(body.get("filter"), dict) else None)
    if proxy_val is not None:
        filter_file = os.path.join(BASE_DIR, "filter_config.json")
        filter_cfg = config.get_filter_config()
        filter_cfg["http_proxy"] = str(proxy_val).strip()
        with open(filter_file, "w", encoding="utf-8") as f:
            json.dump(filter_cfg, f, ensure_ascii=False, indent=2)

    return {"ok": True}


# ----------------- 代理连通性检测接口 -----------------
@app.post("/api/proxy-check")
async def proxy_check_api(payload: dict = Body(...)):
    """快速 TCP 连接测试，判断代理端口是否可达"""
    proxy_url = (payload or {}).get("proxy", "").strip()
    if not proxy_url:
        return {"ok": True, "reachable": False, "message": "未填写代理地址"}
    try:
        parsed = urlparse(proxy_url)
        host = parsed.hostname
        port = parsed.port
        if not host or not port:
            return {"ok": True, "reachable": False, "message": "代理地址格式无效，应为 http://host:port"}
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(2.0)
        result = sock.connect_ex((host, port))
        sock.close()
        if result == 0:
            return {"ok": True, "reachable": True, "message": f"代理 {host}:{port} 连通正常"}
        else:
            return {"ok": True, "reachable": False, "message": f"代理 {host}:{port} 无法连接（端口未开放）"}
    except Exception as e:
        return {"ok": True, "reachable": False, "message": f"检测异常: {e}"}


# ----------------- 大模型 API 连通性与模型检测接口 -----------------
async def _fetch_openai_models(base_url: str, api_key: str) -> list[str]:
    """尝试请求 OpenAI 兼容端点的 /models 接口，返回可用模型 ID 列表"""
    if not base_url:
        return []
    import httpx
    lower = base_url.lower()
    is_local = ("://127.0.0.1" in lower or "://localhost" in lower or "://[::1]" in lower)
    headers = {}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    try:
        async with httpx.AsyncClient(timeout=5.0, trust_env=not is_local) as client:
            resp = await client.get(f"{base_url}/models", headers=headers)
            if resp.status_code != 200:
                return []
            payload = resp.json()
            data = payload.get("data") if isinstance(payload, dict) else None
            if not isinstance(data, list):
                return []
            return [str(item.get("id")) for item in data if isinstance(item, dict) and item.get("id")][:20]
    except Exception:
        return []


@app.post("/api/llm-check")
async def llm_check_api(payload: dict = Body(...)):
    """检测大模型 API 配置是否可正常连通及当前模型是否可用"""
    import time as _time
    import litellm

    os.environ["LITELLM_LOCAL_MODEL_COST_MAP"] = "True"
    os.environ["LITELLM_TELEMETRY"] = "False"

    body = payload if isinstance(payload, dict) else {}
    saved_cfg = config.get_llm_config()

    base_url = config.normalize_base_url(body["base_url"]) if "base_url" in body else saved_cfg.get("base_url", "")
    model = str(body.get("model", saved_cfg.get("model", "")) or "").strip()
    raw_key = body.get("api_key", saved_cfg.get("api_key", ""))
    api_key = saved_cfg.get("api_key", "") if (isinstance(raw_key, str) and "****" in raw_key) else str(raw_key or "").strip()

    test_cfg = {"base_url": base_url, "model": model, "api_key": api_key}
    start_ts = _time.monotonic()
    try:
        llm_kwargs = config.build_litellm_kwargs(test_cfg)
        resp = await litellm.acompletion(
            **llm_kwargs,
            messages=[{"role": "user", "content": "Reply OK"}],
            max_tokens=8,
            temperature=0,
            timeout=20,
        )
        latency_ms = int((_time.monotonic() - start_ts) * 1000)
        reply = (resp.choices[0].message.content or "").strip() if getattr(resp, "choices", None) else ""
        return {
            "ok": True,
            "reachable": True,
            "model": llm_kwargs["model"],
            "base_url": base_url,
            "latency_ms": latency_ms,
            "reply": reply[:40],
            "available_models": [],
            "message": f"连接成功，模型 {llm_kwargs['model']} 响应正常（{latency_ms}ms）",
        }
    except Exception as e:
        latency_ms = int((_time.monotonic() - start_ts) * 1000)
        available_models = await _fetch_openai_models(base_url, api_key)
        err_msg = str(e).strip()
        if len(err_msg) > 220:
            err_msg = err_msg[:220] + "..."
        return {
            "ok": True,
            "reachable": False,
            "model": model or saved_cfg.get("model", ""),
            "base_url": base_url,
            "latency_ms": latency_ms,
            "available_models": available_models,
            "message": f"连接失败: {err_msg}",
        }


@app.get("/api/feeds")
@app.get("/feeds")
def get_feeds_config():
    """返回信源列表配置"""
    return config.get_feeds()


@app.post("/feeds")
@app.post("/api/feeds")
def add_feed(payload: dict = Body(...)):
    """添加单个信源"""
    name = payload.get("name")
    if not name:
        raise HTTPException(status_code=400, detail="信源名称不能为空")
    feeds = config.get_feeds()
    for f in feeds:
        if f.get("name") == name:
            raise HTTPException(status_code=409, detail=f"信源名称 [{name}] 已存在")
    new_feed = {
        "name": name,
        "type": payload.get("type", "rss"),
        "enabled": payload.get("enabled", True),
        "description": payload.get("description", ""),
    }
    if payload.get("url"):
        new_feed["url"] = payload["url"]
    if payload.get("route"):
        new_feed["route"] = payload["route"]
    if payload.get("selectors"):
        new_feed["selectors"] = payload["selectors"]
    if payload.get("max_articles"):
        new_feed["max_articles"] = int(payload["max_articles"])
    feeds.append(new_feed)
    feeds_file = os.path.join(BASE_DIR, "feeds.json")
    with open(feeds_file, "w", encoding="utf-8") as f:
        json.dump(feeds, f, ensure_ascii=False, indent=2)
    return {"ok": True, "feed": new_feed}


@app.get("/api/filter-config")
@app.get("/config/filter")
def get_filter_config_route():
    """返回筛选规则配置"""
    return config.get_filter_config()


@app.get("/api/channels-config")
@app.get("/config/notification")
def get_channels_config_route():
    """返回推送渠道配置（敏感字段脱敏），env 优先 + JSON 兜底"""
    channels_file = os.path.join(BASE_DIR, "channels_config.json")
    ch_data = {}
    if os.path.exists(channels_file):
        try:
            with open(channels_file, "r", encoding="utf-8") as f:
                ch_data = json.load(f)
        except Exception:
            pass

    # 合并 env 变量到 wxpusher config（env 优先）
    wx_effective = config.get_wxpusher_config()
    if "wxpusher" not in ch_data:
        ch_data["wxpusher"] = {"enabled": False, "config": {}}
    if "config" not in ch_data["wxpusher"]:
        ch_data["wxpusher"]["config"] = {}
    wx_cfg = ch_data["wxpusher"]["config"]
    # env 有值则覆盖 JSON 中的空值
    if wx_effective.get("app_token"):
        wx_cfg["app_token"] = wx_effective["app_token"]
    if wx_effective.get("uid"):
        wx_cfg["uid"] = wx_effective["uid"]
    ch_data["wxpusher"]["enabled"] = config.is_wxpusher_enabled()

    # 脱敏
    if "app_token" in wx_cfg:
        wx_cfg["app_token"] = mask_secret(wx_cfg["app_token"])
    if "uid" in wx_cfg:
        wx_cfg["uid"] = mask_secret(wx_cfg["uid"])

    if "telegram" in ch_data and "config" in ch_data["telegram"]:
        tg_cfg = ch_data["telegram"]["config"]
        if "bot_token" in tg_cfg:
            tg_cfg["bot_token"] = mask_secret(tg_cfg["bot_token"])

    if "email" in ch_data and "config" in ch_data["email"]:
        em_cfg = ch_data["email"]["config"]
        if "smtp_pass" in em_cfg:
            em_cfg["smtp_pass"] = mask_secret(em_cfg["smtp_pass"])

    return ch_data


@app.post("/api/feeds/save")
def save_feeds_config(payload: dict | list = Body(...)):
    """保存信源配置到 feeds.json"""
    feeds = payload.get("feeds") if isinstance(payload, dict) and "feeds" in payload else payload
    if not isinstance(feeds, list):
        raise HTTPException(status_code=400, detail="Invalid feeds payload")
    feeds_file = os.path.join(BASE_DIR, "feeds.json")
    with open(feeds_file, "w", encoding="utf-8") as f:
        json.dump(feeds, f, ensure_ascii=False, indent=2)
    return {"ok": True}


@app.patch("/api/feeds/{feed_name}")
def patch_feed_config(feed_name: str, payload: dict = Body(...)):
    """更新单个信源配置（按 name 匹配）"""
    feeds = config.get_feeds()
    found = False
    for f in feeds:
        if f.get("name") == feed_name:
            if "name" in payload:
                f["name"] = payload["name"]
            if "url" in payload:
                f["url"] = payload["url"]
            if "route" in payload:
                f["route"] = payload["route"]
            if "description" in payload:
                f["description"] = payload["description"]
            if "enabled" in payload:
                f["enabled"] = bool(payload["enabled"])
            if "max_articles" in payload:
                val = payload["max_articles"]
                if val is None or val == "":
                    f.pop("max_articles", None)
                else:
                    f["max_articles"] = int(val)
            if "selectors" in payload:
                sel = payload["selectors"]
                if sel is None or sel == "":
                    f.pop("selectors", None)
                elif isinstance(sel, dict):
                    f["selectors"] = sel
            found = True
            break
    if not found:
        raise HTTPException(status_code=404, detail="信源未找到")
    feeds_file = os.path.join(BASE_DIR, "feeds.json")
    with open(feeds_file, "w", encoding="utf-8") as f:
        json.dump(feeds, f, ensure_ascii=False, indent=2)
    return {"ok": True}


@app.delete("/feeds/{feed_name}")
@app.delete("/api/feeds/{feed_name}")
def delete_feed(feed_name: str):
    """删除单个信源"""
    feeds = config.get_feeds()
    new_feeds = [f for f in feeds if f.get("name") != feed_name]
    if len(new_feeds) == len(feeds):
        raise HTTPException(status_code=404, detail="信源未找到")
    feeds_file = os.path.join(BASE_DIR, "feeds.json")
    with open(feeds_file, "w", encoding="utf-8") as f:
        json.dump(new_feeds, f, ensure_ascii=False, indent=2)
    return {"ok": True}


FEED_GROUPS_FILE = os.path.join(BASE_DIR, "feed_groups.json")


def _load_feed_groups() -> list:
    """从 feed_groups.json 加载信源组列表"""
    if os.path.exists(FEED_GROUPS_FILE):
        try:
            with open(FEED_GROUPS_FILE, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass
    return []


def _save_feed_groups(groups: list):
    """保存信源组列表到 feed_groups.json"""
    with open(FEED_GROUPS_FILE, "w", encoding="utf-8") as f:
        json.dump(groups, f, ensure_ascii=False, indent=2)


@app.get("/api/feed-groups")
def get_feed_groups():
    """返回所有已保存的信源组"""
    return {"groups": _load_feed_groups()}


@app.post("/api/feed-groups/save")
def save_feed_group(payload: dict = Body(...)):
    """保存或更新一个信源组（按 name 去重）"""
    group_name = payload.get("name", "").strip()
    if not group_name:
        raise HTTPException(status_code=400, detail="信源组名称不能为空")
    feeds_state = payload.get("feeds", [])
    if not isinstance(feeds_state, list):
        raise HTTPException(status_code=400, detail="feeds 字段必须是数组")

    new_group = {
        "name": group_name,
        "feeds": feeds_state,
        "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }

    groups = _load_feed_groups()
    # 按名称去重更新
    found = False
    for i, g in enumerate(groups):
        if g.get("name") == group_name:
            groups[i] = new_group
            found = True
            break
    if not found:
        groups.append(new_group)

    _save_feed_groups(groups)
    return {"ok": True, "groups": groups}


@app.delete("/api/feed-groups/{group_name}")
def delete_feed_group(group_name: str):
    """删除一个信源组"""
    groups = _load_feed_groups()
    groups = [g for g in groups if g.get("name") != group_name]
    _save_feed_groups(groups)
    return {"ok": True, "groups": groups}


@app.post("/api/feed-discover")
async def discover_feeds_api(request: Request):
    """纯程序化信源发现：搜索引擎 + RSS 自动发现 + feedparser 验证"""
    body = await request.json()
    input_text = body.get("keyword", "").strip()
    if not input_text:
        return JSONResponse({"error": "请输入关键词或网站 URL"}, status_code=400)

    try:
        result = await fd.discover_feeds(input_text)
        return result
    except Exception as e:
        logger.error(f"feed-discover error: {e}")
        return JSONResponse({"error": f"发现失败: {str(e)}"}, status_code=500)


@app.post("/api/filter-config/save")
def save_filter_config(payload: dict = Body(...)):
    """保存筛选偏好配置到 filter_config.json（自动同步键名映射）"""
    filter_file = os.path.join(BASE_DIR, "filter_config.json")
    existing = {}
    if os.path.exists(filter_file):
        try:
            with open(filter_file, "r", encoding="utf-8") as f:
                existing = json.load(f)
        except Exception:
            pass
    existing.update(payload)

    # 键名同步：exclude_topics（逗号分隔字符串）→ exclude_rules（数组）
    if "exclude_topics" in payload:
        raw = payload["exclude_topics"]
        if isinstance(raw, str):
            existing["exclude_rules"] = [x.strip() for x in raw.split(",") if x.strip()]
        elif isinstance(raw, list):
            existing["exclude_rules"] = raw
        else:
            existing["exclude_rules"] = []

    # 键名同步：max_article_age_hours → time_range_hours
    if "max_article_age_hours" in payload:
        try:
            existing["time_range_hours"] = int(payload["max_article_age_hours"])
        except (ValueError, TypeError):
            pass

    with open(filter_file, "w", encoding="utf-8") as f:
        json.dump(existing, f, ensure_ascii=False, indent=2)
    return {"ok": True}


def merge_unmask(new_data, old_data):
    """如果提交的值包含 **** 脱敏占位符，保留原有数据中的对应字段值"""
    if isinstance(new_data, dict) and isinstance(old_data, dict):
        res = {}
        for k, v in new_data.items():
            if k in old_data:
                res[k] = merge_unmask(v, old_data[k])
            else:
                res[k] = v
        return res
    elif isinstance(new_data, str) and "****" in new_data:
        return old_data if isinstance(old_data, str) else new_data
    else:
        return new_data


def _sync_env_var(key: str, value: str):
    """同步更新 .env 文件中的指定变量（不存在则追加）"""
    env_file = os.path.join(BASE_DIR, ".env")
    lines = []
    if os.path.exists(env_file):
        with open(env_file, "r", encoding="utf-8") as f:
            lines = f.readlines()
    found = False
    new_lines = []
    for line in lines:
        if line.strip().startswith(key + "="):
            new_lines.append(f"{key}={value}\n")
            found = True
        else:
            new_lines.append(line)
    if not found:
        if new_lines and not new_lines[-1].endswith(("\n", "\r")):
            new_lines[-1] = new_lines[-1] + "\n"
        new_lines.append(f"{key}={value}\n")
    with open(env_file, "w", encoding="utf-8") as f:
        f.writelines(new_lines)


@app.post("/api/channels-config/save")
def save_channels_config(payload: dict = Body(...)):
    """保存推送渠道配置到 channels_config.json（自动还原脱敏占位符）"""
    channels_file = os.path.join(BASE_DIR, "channels_config.json")
    old_data = {}
    if os.path.exists(channels_file):
        try:
            with open(channels_file, "r", encoding="utf-8") as f:
                old_data = json.load(f)
        except Exception:
            pass
    merged = merge_unmask(payload, old_data)
    with open(channels_file, "w", encoding="utf-8") as f:
        json.dump(merged, f, ensure_ascii=False, indent=2)

    # 同步更新 os.environ 和 .env 文件中的 WXPUSHER_ENABLED，防止 env 旧值覆盖 JSON
    wx_enabled = bool(merged.get("wxpusher", {}).get("enabled", False))
    os.environ["WXPUSHER_ENABLED"] = "true" if wx_enabled else "false"
    _sync_env_var("WXPUSHER_ENABLED", "true" if wx_enabled else "false")

    return {"ok": True}


# Skill 文件支持的扩展名（统一白名单）
SKILL_VALID_EXTS = {".md", ".txt", ".json", ".yaml", ".yml"}
# Skill 内容总量上限（字符），防止 system prompt token 溢出
SKILL_MAX_CHARS = 80000
# Skill 文件数量上限
SKILL_MAX_FILES = 50


def _list_skill_files(path: str) -> list:
    """递归扫描 Skill 文件夹，返回所有有效文件的相对路径列表（排序）"""
    result = []
    if not path or not os.path.isdir(path):
        return result
    for root, _, files in os.walk(path):
        for file in files:
            ext = os.path.splitext(file)[1].lower()
            if ext in SKILL_VALID_EXTS and not file.startswith("."):
                full_path = os.path.join(root, file)
                rel_path = os.path.relpath(full_path, path)
                result.append(rel_path)
    return sorted(result)


@app.get("/api/skill/path")
@app.get("/skill/path")
@app.get("/skill/info")
def get_skill_path():
    """获取 Skill 文件夹路径及识别到的文件列表（递归）"""
    path = database.get_setting("skill_folder_path", "")
    files = _list_skill_files(path) if path else []
    return {
        "ok": True,
        "path": path,
        "files": files,
        "loaded": bool(path and os.path.isdir(path)),
        "skill_dir": path,
        "skill_name": os.path.basename(path) if path else ""
    }


@app.post("/api/skill/path/save")
def save_skill_path(payload: dict = Body(...)):
    """保存 Skill 文件夹路径"""
    path = payload.get("path", "").strip().strip('"').strip("'")
    if not path or not os.path.isdir(path):
        return {"ok": False, "error": "路径不存在，请检查输入"}
    database.set_setting("skill_folder_path", path)
    files = _list_skill_files(path)
    return {"ok": True, "files": files}


@app.get("/api/skill/load")
def load_skills():
    """递归读取 Skill 文件夹内所有技能文件内容（含大小限制保护）"""
    path = database.get_setting("skill_folder_path", "")
    skills = []
    total_chars = 0
    truncated = False
    if path and os.path.isdir(path):
        for root, _, files in os.walk(path):
            for file in files:
                ext = os.path.splitext(file)[1].lower()
                if ext not in SKILL_VALID_EXTS or file.startswith("."):
                    continue
                full_path = os.path.join(root, file)
                rel_path = os.path.relpath(full_path, path)
                try:
                    with open(full_path, "r", encoding="utf-8", errors="ignore") as f:
                        content = f.read()
                except Exception as e:
                    logger.warning(f"读取 Skill 文件 {file} 失败: {e}")
                    continue
                # 超出总字符上限时截断当前文件并停止
                if total_chars + len(content) > SKILL_MAX_CHARS:
                    remaining = SKILL_MAX_CHARS - total_chars
                    if remaining > 500:
                        content = content[:remaining] + "\n\n[... 文件内容因总体大小限制被截断 ...]"
                        skills.append({"filename": rel_path, "content": content})
                        total_chars += len(content)
                    truncated = True
                    break
                skills.append({"filename": rel_path, "content": content})
                total_chars += len(content)
                if len(skills) >= SKILL_MAX_FILES:
                    truncated = True
                    break
            if truncated:
                break
    return {"skills": skills, "total_chars": total_chars, "truncated": truncated}


@app.post("/api/skill/write")
async def write_article_with_skill(payload: dict = Body(...)):
    """根据 Skill 和主题生成文章"""
    topic = payload.get("topic", "").strip()
    if not topic:
        raise HTTPException(status_code=400, detail="文章主题不能为空")

    reference_urls = payload.get("reference_urls", [])
    extra_instruction = payload.get("extra_instruction", "").strip()

    skills_res = load_skills()
    skills_list = skills_res.get("skills", [])
    truncated = skills_res.get("truncated", False)
    path = database.get_setting("skill_folder_path", "")

    if not path or not os.path.isdir(path):
        raise HTTPException(status_code=400, detail="请先设置 Skill 文件夹路径")

    if truncated:
        logger.warning(f"Skill 内容超过 {SKILL_MAX_CHARS} 字符上限被截断，仅加载 {len(skills_list)} 个文件")

    system_parts = ["你是一位专业的技术/资讯写作专家。以下是为你提供的 Skill 定制文件与写作规范：\n"]
    for s in skills_list:
        system_parts.append(f"=== 文件: {s['filename']} ===\n{s['content']}\n")
    system_parts.append("请严格遵循上述 Skill 文件中的角色定位、写作风格和规范指引撰写文章。")
    system_prompt = "\n".join(system_parts)

    user_parts = [f"请撰写一篇文章，主题/标题为：{topic}\n"]
    if extra_instruction:
        user_parts.append(f"补充要求：{extra_instruction}\n")
    if reference_urls:
        urls_str = "\n".join(reference_urls) if isinstance(reference_urls, list) else str(reference_urls)
        user_parts.append(f"参考链接（请模仿其写作风格与文章结构）：\n{urls_str}\n")
    user_prompt = "\n".join(user_parts)

    import litellm
    os.environ["LITELLM_LOCAL_MODEL_COST_MAP"] = "True"
    os.environ["LITELLM_TELEMETRY"] = "False"

    try:
        llm_kwargs = config.build_litellm_kwargs()
        response = await litellm.acompletion(
            **llm_kwargs,
            messages=[
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt}
            ],
            temperature=0.7
        )
        content = response.choices[0].message.content
        token_used = response.usage.total_tokens if hasattr(response, "usage") and response.usage else 0
        database.increment_total_tokens(token_used)
        return {"content": content, "token_used": token_used}
    except Exception as e:
        logger.error(f"写文章 LiteLLM 调用失败: {e}")
        raise HTTPException(status_code=500, detail=f"LLM 生成失败: {str(e)}")


@app.post("/api/humanize")
async def humanize_text(payload: dict = Body(...)):
    """降 AIGC 文章润色改写（支持单步/两步模式）

    steps: "both" (两步全做) | "step1" (仅语义改写) | "step2" (仅人性化)
    返回: {result, step1_result, method, token_used, char_original, char_step1, char_final, diff_final}
    """
    text = payload.get("text", "").strip()
    if not text:
        raise HTTPException(status_code=400, detail="需处理的文本内容不能为空")

    steps = payload.get("steps", "both")
    char_original = len(text)

    import litellm
    os.environ["LITELLM_LOCAL_MODEL_COST_MAP"] = "True"
    os.environ["LITELLM_TELEMETRY"] = "False"
    llm_kwargs = config.build_litellm_kwargs()

    total_tokens = 0
    step1_result = ""
    final_result = ""
    method = "llm_rewrite"

    # 尝试 humanize_text_lib 本地工具库
    humanize_dir = os.path.join(BASE_DIR, "humanize_text_lib")
    humanize_available = False
    if os.path.isdir(humanize_dir):
        entry_files = ["main.py", "app.py", "humanize.py", "humanizer.py", "core.py"]
        for entry in entry_files:
            entry_path = os.path.join(humanize_dir, entry)
            if os.path.isfile(entry_path):
                humanize_available = True
                break

    # Step 1: AIGC-Killer-Pro 语义改写
    if steps in ("both", "step1"):
        if humanize_available:
            try:
                import subprocess
                proc = subprocess.run(
                    [os.sys.executable, entry_path, text],
                    capture_output=True, text=True, timeout=30, cwd=humanize_dir
                )
                if proc.returncode == 0 and proc.stdout.strip():
                    step1_result = proc.stdout.strip()
                    method = "humanize_lib"
            except Exception as ex:
                logger.warning(f"调用 humanize_text_lib 失败: {ex}")

        if not step1_result:
            # LLM 语义改写
            prompt_s1 = (
                "对下面这篇文章执行语义改写，去除AI写作特征（模板化表达、机械化句式），"
                "保持原文核心信息不变，语言自然流畅，像真实人类写作风格：\n\n{text}"
            ).format(text=text)
            try:
                response = await litellm.acompletion(
                    **llm_kwargs,
                    messages=[{"role": "user", "content": prompt_s1}],
                    temperature=0.7
                )
                step1_result = response.choices[0].message.content
                total_tokens += response.usage.total_tokens if hasattr(response, "usage") and response.usage else 0
            except Exception as e:
                logger.error(f"Step1 语义改写失败: {e}")
                raise HTTPException(status_code=500, detail=f"Step1 改写失败: {str(e)}")
    else:
        step1_result = text  # 跳过 step1，原样传给 step2

    char_step1 = len(step1_result)

    # Step 2: Humanize-Text 人性化（翻译链）
    if steps in ("both", "step2"):
        if steps == "step2":
            # 仅 step2 时，step1_result 就是输入原文
            step1_result = text
            char_step1 = char_original

        prompt_s2 = (
            "对以下文章进行人性化润色，使其读起来更像真实人类写作，"
            "调整句式节奏、增加口语化表达，保持核心信息不变：\n\n{text}"
        ).format(text=step1_result)
        try:
            response = await litellm.acompletion(
                **llm_kwargs,
                messages=[{"role": "user", "content": prompt_s2}],
                temperature=0.8
            )
            final_result = response.choices[0].message.content
            total_tokens += response.usage.total_tokens if hasattr(response, "usage") and response.usage else 0
        except Exception as e:
            logger.error(f"Step2 人性化处理失败: {e}")
            final_result = step1_result  # 失败时回退到 step1 结果
    else:
        final_result = step1_result  # 仅 step1 时，最终结果就是 step1 结果

    char_final = len(final_result)

    # 生成 diff（原文 vs 最终结果）
    diff_final = _generate_diff(text, final_result)

    if total_tokens > 0:
        database.increment_total_tokens(total_tokens)

    return {
        "result": final_result,
        "step1_result": step1_result,
        "final_result": final_result,
        "method": method,
        "token_used": total_tokens,
        "char_original": char_original,
        "char_step1": char_step1,
        "char_final": char_final,
        "diff_final": diff_final
    }


def _generate_diff(original: str, modified: str) -> list:
    """生成简易 diff 序列，用于前端彩色渲染"""
    import difflib
    sm = difflib.SequenceMatcher(None, original, modified)
    diff_segments = []
    for op, i1, i2, j1, j2 in sm.get_opcodes():
        if op == "equal":
            diff_segments.append({"type": "equal", "text": original[i1:i2]})
        elif op == "replace":
            diff_segments.append({"type": "delete", "text": original[i1:i2]})
            diff_segments.append({"type": "insert", "text": modified[j1:j2]})
        elif op == "delete":
            diff_segments.append({"type": "delete", "text": original[i1:i2]})
        elif op == "insert":
            diff_segments.append({"type": "insert", "text": modified[j1:j2]})
    return diff_segments


async def run_pipeline_task(run_id: str, feeds: list):
    """后台完整五步链路执行，嵌入互斥锁 + 取消检测 + 异常捕获"""
    global _pipeline_running
    if _pipeline_running:
        logger.warning(f"Run {run_id}: 上一轮尚未结束，跳过本次执行")
        database.update_run(run_id, status="skipped")
        return
    _pipeline_running = True
    try:
        if run_id in CANCELLED_RUNS:
            logger.info(f"Run {run_id} 在开始前已被取消，中途退出")
            return

        # 第一步：爬取 + 时间筛选 + 去重检查
        fetch_result = await scraper.fetch_all_sources(feeds)
        raw_articles = fetch_result.get("articles", [])
        raw_count = fetch_result.get("raw_count", 0)

        # 管线层强制：单信源篇数硬限（爬取层之后的第二道闸）
        try:
            _src_limits = {}
            for _f in feeds:
                _n = _f.get("name")
                _m = _f.get("max_articles")
                if _n and _m is not None:
                    _src_limits[_n] = int(_m)
            if _src_limits:
                from collections import defaultdict as _ddict
                _grouped = _ddict(list)
                for _a in raw_articles:
                    _grouped[_a.get("source_name", "Unknown")].append(_a)
                _capped = []
                for _src, _arts in _grouped.items():
                    _lim = _src_limits.get(_src)
                    if _lim is not None and len(_arts) > _lim:
                        logger.warning(f"管线层硬限: [{_src}] {len(_arts)} → {_lim} 篇")
                        _capped.extend(_arts[:_lim])
                    else:
                        _capped.extend(_arts)
                raw_articles = _capped
        except Exception as _e:
            logger.warning(f"管线层硬限执行异常（不影响流程）: {_e}")

        if run_id in CANCELLED_RUNS:
            logger.info(f"Run {run_id} 爬取后被取消，退出")
            return

        # 第二步：全部原始文章写入 articles 表（tier=null）
        for art in raw_articles:
            database.insert_article({
                "run_id": run_id,
                "url": art["url"],
                "title": art["title"],
                "published_at": art.get("published_at", ""),
                "summary": None,
                "tier": None,
                "source_name": art.get("source_name", ""),
            })
        database.update_run(run_id, fetched_count=len(raw_articles), raw_count=raw_count)

        if run_id in CANCELLED_RUNS:
            logger.info(f"Run {run_id} 存表后被取消，退出")
            return

        # 第三步：AI 剔除 + T1/T2 分档 + 摘要生成 + 更新 articles & runs 表
        filtered_articles = await ai_filter.run_ai_filter(raw_articles, run_id)

        if run_id in CANCELLED_RUNS:
            logger.info(f"Run {run_id} AI筛选后被取消，退出")
            return

        # 第四步：更新 dedup 表
        for art in filtered_articles:
            database.add_to_dedup(art["url"], art["title"], tier=art.get("tier"))

        # 第五步：WxPusher 推送（enabled 时执行）
        await push.push_articles(filtered_articles)

        # 第六步：更新 run status = done
        database.update_run(run_id, status="done")
        logger.info(
            f"Run {run_id} 执行成功！RSS原始: {raw_count} 条，去重后: {len(raw_articles)} 篇，AI筛选剩余: {len(filtered_articles)} 篇"
        )
    except Exception as e:
        logger.error(f"Run {run_id} 后台处理发生异常: {e}", exc_info=True)
        database.update_run(run_id, status="failed")
    finally:
        _pipeline_running = False
        current_run = database.get_run(run_id)
        if current_run and current_run.get("status") == "running":
            database.update_run(run_id, status="failed")


@app.post("/api/run/start")
@app.post("/run")
def start_run(background_tasks: BackgroundTasks):
    """启动一次爬取与 AI 处理流程（异步后台执行），立刻返回 run_id"""
    global _pipeline_running
    if _pipeline_running:
        return JSONResponse(
            status_code=409,
            content={"detail": "上一轮尚未结束，请等待完成后再启动", "status": "busy"},
        )
    run_id = f"run_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    feeds = config.get_feeds()
    enabled_feeds = [f for f in feeds if f.get("enabled", True) is not False]

    database.create_run(run_id, len(enabled_feeds), model=config.get_llm_config().get("model", ""))
    background_tasks.add_task(run_pipeline_task, run_id, enabled_feeds)

    return {"run_id": run_id, "status": "running"}


@app.get("/api/run/{run_id}/status")
def get_run_status(run_id: str):
    """查询某次运行的当前状态和进度"""
    run_info = database.get_run(run_id)
    if not run_info:
        raise HTTPException(status_code=404, detail="Run not found")
    res = dict(run_info)
    res["run_id"] = res["id"]
    return res


@app.post("/api/run/{run_id}/cancel")
@app.post("/api/cancel/{run_id}")
def cancel_run(run_id: str):
    """取消正在运行的任务（在下一个检查点生效）"""
    run_info = database.get_run(run_id)
    if not run_info:
        raise HTTPException(status_code=404, detail="Run not found")
    if run_info.get("status") != "running":
        return {"run_id": run_id, "status": run_info["status"], "message": "任务已结束，无需取消"}
    CANCELLED_RUNS.add(run_id)
    logger.info(f"Run {run_id} 已请求取消")
    return {"run_id": run_id, "status": "cancelling"}


# ══════════════════════════════════════════════════════════
#  调度配置 API
# ══════════════════════════════════════════════════════════

@app.get("/config/scheduler")
def get_scheduler_config():
    """返回当前调度配置 + 下次执行时间戳 + 服务器时间"""
    cfg = _load_scheduler_config()
    next_run_ts = 0
    # 从 APScheduler 获取下次触发时间
    for job in scheduler.get_jobs():
        if job.id.startswith("auto_run_"):
            next_fire = job.next_run_time
            if next_fire:
                ts = next_fire.timestamp()
                if next_run_ts == 0 or ts < next_run_ts:
                    next_run_ts = ts
    return {
        "mode": cfg.get("mode", "absolute"),
        "absolute_times": cfg.get("absolute_times", []),
        "interval_seconds": cfg.get("interval_seconds", 7200),
        "enabled": cfg.get("enabled", False),
        "next_run_timestamp": next_run_ts,
        "server_time": datetime.now(timezone.utc).timestamp(),
    }


@app.post("/config/scheduler")
def save_scheduler_config(payload: dict = Body(...)):
    """保存调度配置，即时生效（重建 APScheduler job）"""
    mode = payload.get("mode", "absolute")
    if mode not in ("absolute", "relative"):
        raise HTTPException(status_code=400, detail="mode 必须为 absolute 或 relative")

    absolute_times = payload.get("absolute_times", [])
    # 校验格式
    for t in absolute_times:
        parts = t.strip().split(":")
        if len(parts) != 2 or not parts[0].isdigit() or not parts[1].isdigit():
            raise HTTPException(status_code=400, detail=f"时间格式错误: {t}，应为 HH:MM")

    interval_seconds = int(payload.get("interval_seconds", 7200))
    if interval_seconds < 60:
        raise HTTPException(status_code=400, detail="间隔秒数不能小于 60")

    enabled = bool(payload.get("enabled", False))
    cfg = {
        "mode": mode,
        "absolute_times": absolute_times,
        "interval_seconds": interval_seconds,
        "enabled": enabled,
    }
    _save_scheduler_config(cfg)
    _rebuild_scheduler_jobs(cfg)

    # 计算下次运行时间返回给前端
    next_run_ts = 0
    for job in scheduler.get_jobs():
        if job.id.startswith("auto_run_"):
            next_fire = job.next_run_time
            if next_fire:
                ts = next_fire.timestamp()
                if next_run_ts == 0 or ts < next_run_ts:
                    next_run_ts = ts

    logger.info(f"调度配置已更新: mode={mode}, enabled={enabled}, next_run={next_run_ts}")
    return {
        "mode": mode,
        "absolute_times": absolute_times,
        "interval_seconds": interval_seconds,
        "enabled": enabled,
        "next_run_timestamp": next_run_ts,
        "server_time": datetime.now(timezone.utc).timestamp(),
    }


# ══════════════════════════════════════════════════════════
#  试运行 API
# ══════════════════════════════════════════════════════════

@app.post("/run/dry-run")
async def dry_run(background_tasks: BackgroundTasks):
    """试运行：走完整 pipeline 但跳过推送"""
    global _pipeline_running
    if _pipeline_running:
        return JSONResponse(status_code=409, content={"detail": "上一轮尚未结束"})

    feeds = config.get_feeds()
    enabled_feeds = [f for f in feeds if f.get("enabled", True) is not False]

    try:
        # 第一步：爬取
        fetch_result = await scraper.fetch_all_sources(enabled_feeds)
        raw_articles = fetch_result.get("articles", [])

        if not raw_articles:
            return {"report_content": None, "message": "本时段未获取到符合条件的资讯"}

        # 第二步：AI 筛选（使用当前筛选偏好）
        run_id = f"dry_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
        filtered_articles = await ai_filter.run_ai_filter(raw_articles, run_id)

        if not filtered_articles:
            return {"report_content": None, "message": "AI 筛选后无符合条件的文章"}

        # 构建预览内容（与前端 renderPreviewReport 格式兼容）
        sorted_arts = sorted(filtered_articles, key=lambda a: 0 if a.get("tier") == "T1" else 1)
        lines = []
        for art in sorted_arts:
            tier = art.get("tier", "T2")
            title = art.get("title", "")
            summary = art.get("summary", "")
            source = art.get("source_name", "")
            url = art.get("url", "")
            lines.append(f"【{tier}】{title}\n  来源: {source} | 摘要: {summary}\n  链接: {url}")
        report = "\n\n".join(lines)

        return {"report_content": report, "is_dry_run": True, "filtered_count": len(filtered_articles)}

    except Exception as e:
        logger.error(f"试运行失败: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"试运行失败: {str(e)}")


@app.post("/run/dry-run/custom")
async def dry_run_custom(interest_focus: str = "", exclude_topics: str = "", background_tasks: BackgroundTasks = None):
    """自定义偏好试运行：覆盖 interest_focus / exclude_topics"""
    global _pipeline_running
    if _pipeline_running:
        return JSONResponse(status_code=409, content={"detail": "上一轮尚未结束"})

    feeds = config.get_feeds()
    enabled_feeds = [f for f in feeds if f.get("enabled", True) is not False]

    # 读取当前筛选配置，覆盖指定字段
    filter_cfg = config.get_filter_config()
    if interest_focus:
        filter_cfg["interest_focus"] = interest_focus
    if exclude_topics:
        raw = [x.strip() for x in exclude_topics.split(",") if x.strip()]
        filter_cfg["exclude_rules"] = raw
        filter_cfg["exclude_topics"] = raw

    try:
        fetch_result = await scraper.fetch_all_sources(enabled_feeds)
        raw_articles = fetch_result.get("articles", [])

        if not raw_articles:
            return {"report_content": None, "message": "本时段未获取到符合条件的资讯"}

        run_id = f"dry_custom_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
        filtered_articles = await ai_filter.run_ai_filter(
            raw_articles, run_id, override_filter_cfg=filter_cfg
        )

        if not filtered_articles:
            return {"report_content": None, "message": "AI 筛选后无符合条件的文章"}

        sorted_arts = sorted(filtered_articles, key=lambda a: 0 if a.get("tier") == "T1" else 1)
        lines = []
        for art in sorted_arts:
            tier = art.get("tier", "T2")
            title = art.get("title", "")
            summary = art.get("summary", "")
            source = art.get("source_name", "")
            url = art.get("url", "")
            lines.append(f"【{tier}】{title}\n  来源: {source} | 摘要: {summary}\n  链接: {url}")
        report = "\n\n".join(lines)

        return {"report_content": report, "is_dry_run": True, "filtered_count": len(filtered_articles)}

    except Exception as e:
        logger.error(f"自定义偏好试运行失败: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"试运行失败: {str(e)}")
