import os
import json
import logging
from datetime import datetime
from fastapi import FastAPI, BackgroundTasks, HTTPException, Body
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse

import config
import database
import scraper
import ai_filter
import push

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("app")

app = FastAPI(title="AI News Bot Backend")

BASE_DIR = os.path.dirname(os.path.abspath(__file__))

# 全局取消运行集合
CANCELLED_RUNS = set()

# 允许跨域（CORS 全开，本地开发用）
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.on_event("startup")
def startup_event():
    database.init_db()
    logger.info("Database initialized successfully.")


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


@app.get("/")
def read_root():
    """返回 dashboard.html 页面内容"""
    dashboard_path = os.path.join(BASE_DIR, "dashboard.html")
    if os.path.exists(dashboard_path):
        return FileResponse(dashboard_path)
    return JSONResponse(status_code=404, content={"ok": False, "error": "dashboard.html not found"})


@app.get("/api/status")
@app.get("/status")
def get_status():
    """返回服务状态"""
    return {"status": "ok", "db_ready": True}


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
    """返回去重库全部内容（每条含 url, title, added_at）"""
    return database.get_dedup_list()


# ----------------- 任务 2-2：新增清空去重库接口 -----------------
@app.post("/api/dedup/clear")
def clear_dedup_route():
    """清空 dedup 表所有记录"""
    cleared_count = database.clear_dedup()
    return {"ok": True, "cleared": cleared_count}


# ----------------- 任务 2-3：新增取消运行接口 -----------------
@app.post("/api/run/{run_id}/cancel")
def cancel_run(run_id: str):
    """手动触发单次运行的终止"""
    run_info = database.get_run(run_id)
    if not run_info:
        raise HTTPException(status_code=404, detail="Run not found")
    CANCELLED_RUNS.add(run_id)
    database.update_run(run_id, status="cancelled")
    logger.info(f"Run {run_id} 已手动触发取消")
    return {"ok": True}


@app.get("/api/feeds")
@app.get("/feeds")
def get_feeds_config():
    """返回信源列表配置"""
    return config.get_feeds()


@app.get("/api/filter-config")
@app.get("/config/filter")
def get_filter_config_route():
    """返回筛选规则配置"""
    return config.get_filter_config()


@app.get("/api/channels-config")
@app.get("/config/notification")
def get_channels_config_route():
    """返回推送渠道配置（敏感字段脱敏）"""
    channels_file = os.path.join(BASE_DIR, "channels_config.json")
    ch_data = {}
    if os.path.exists(channels_file):
        try:
            with open(channels_file, "r", encoding="utf-8") as f:
                ch_data = json.load(f)
        except Exception:
            pass

    if "wxpusher" in ch_data and "config" in ch_data["wxpusher"]:
        wx_cfg = ch_data["wxpusher"]["config"]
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


@app.post("/api/filter-config/save")
def save_filter_config(payload: dict = Body(...)):
    """保存筛选偏好配置到 filter_config.json"""
    filter_file = os.path.join(BASE_DIR, "filter_config.json")
    existing = {}
    if os.path.exists(filter_file):
        try:
            with open(filter_file, "r", encoding="utf-8") as f:
                existing = json.load(f)
        except Exception:
            pass
    existing.update(payload)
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
    return {"ok": True}


@app.get("/api/skill/path")
def get_skill_path():
    """获取 Skill 文件夹路径及识别到的文件列表"""
    path = database.get_setting("skill_folder_path", "")
    if path and os.path.isdir(path):
        try:
            files = [
                f for f in os.listdir(path)
                if os.path.isfile(os.path.join(path, f)) and not f.startswith(".")
            ]
            return {"path": path, "files": sorted(files)}
        except Exception:
            pass
    return {"path": path, "files": []}


@app.post("/api/skill/path/save")
def save_skill_path(payload: dict = Body(...)):
    """保存 Skill 文件夹路径"""
    path = payload.get("path", "").strip().strip('"').strip("'")
    if not path or not os.path.isdir(path):
        return {"ok": False, "error": "路径不存在，请检查输入"}
    database.set_setting("skill_folder_path", path)
    files = [
        f for f in os.listdir(path)
        if os.path.isfile(os.path.join(path, f)) and not f.startswith(".")
    ]
    return {"ok": True, "files": sorted(files)}


@app.get("/api/skill/load")
def load_skills():
    """递归读取 Skill 文件夹内所有 .md / .txt / .json 文件内容"""
    path = database.get_setting("skill_folder_path", "")
    skills = []
    if path and os.path.isdir(path):
        valid_exts = {".md", ".txt", ".json"}
        for root, _, files in os.walk(path):
            for file in files:
                ext = os.path.splitext(file)[1].lower()
                if ext in valid_exts and not file.startswith("."):
                    full_path = os.path.join(root, file)
                    rel_path = os.path.relpath(full_path, path)
                    try:
                        with open(full_path, "r", encoding="utf-8", errors="ignore") as f:
                            content = f.read()
                        skills.append({"filename": rel_path, "content": content})
                    except Exception as e:
                        logger.warning(f"读取 Skill 文件 {file} 失败: {e}")
    return {"skills": skills}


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
    path = database.get_setting("skill_folder_path", "")

    if not path or not os.path.isdir(path):
        raise HTTPException(status_code=400, detail="请先设置 Skill 文件夹路径")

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

    llm_cfg = config.get_llm_config()
    model_name = llm_cfg.get("model", "mimo-v2.5")
    if not (model_name.startswith("openai/") or "/" in model_name):
        model_name = f"openai/{model_name}"

    import litellm
    os.environ["LITELLM_LOCAL_MODEL_COST_MAP"] = "True"
    os.environ["LITELLM_TELEMETRY"] = "False"

    try:
        response = await litellm.acompletion(
            model=model_name,
            api_key=llm_cfg["api_key"],
            api_base=llm_cfg["base_url"],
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
    """降 AIGC 文章润色改写"""
    text = payload.get("text", "").strip()
    if not text:
        raise HTTPException(status_code=400, detail="需处理的文本内容不能为空")

    humanize_dir = os.path.join(BASE_DIR, "humanize_text_lib")

    if os.path.isdir(humanize_dir):
        entry_files = ["main.py", "app.py", "humanize.py", "humanizer.py", "core.py"]
        for entry in entry_files:
            entry_path = os.path.join(humanize_dir, entry)
            if os.path.isfile(entry_path):
                try:
                    import subprocess
                    proc = subprocess.run(
                        [os.sys.executable, entry_path, text],
                        capture_output=True,
                        text=True,
                        timeout=30,
                        cwd=humanize_dir
                    )
                    if proc.returncode == 0 and proc.stdout.strip():
                        return {"result": proc.stdout.strip(), "method": "humanize_lib"}
                except Exception as ex:
                    logger.warning(f"调用 humanize_text_lib/{entry} 失败: {ex}")

    prompt = f"请对以下文章进行改写，使其读起来更像真实的人类写作风格，减少AI生成的痕迹，保持原文核心信息不变，语言自然流畅：\n\n{text}"
    llm_cfg = config.get_llm_config()
    model_name = llm_cfg.get("model", "mimo-v2.5")
    if not (model_name.startswith("openai/") or "/" in model_name):
        model_name = f"openai/{model_name}"

    import litellm
    os.environ["LITELLM_LOCAL_MODEL_COST_MAP"] = "True"
    os.environ["LITELLM_TELEMETRY"] = "False"

    try:
        response = await litellm.acompletion(
            model=model_name,
            api_key=llm_cfg["api_key"],
            api_base=llm_cfg["base_url"],
            messages=[
                {"role": "user", "content": prompt}
            ],
            temperature=0.7
        )
        content = response.choices[0].message.content
        token_used = response.usage.total_tokens if hasattr(response, "usage") and response.usage else 0
        database.increment_total_tokens(token_used)
        return {"result": content, "method": "llm_rewrite", "token_used": token_used}
    except Exception as e:
        logger.error(f"降 AIGC LLM 改写失败: {e}")
        raise HTTPException(status_code=500, detail=f"改写失败: {str(e)}")


async def run_pipeline_task(run_id: str, feeds: list):
    """后台完整五步链路执行，嵌入中途取消检测和完整异常捕获防护"""
    try:
        if run_id in CANCELLED_RUNS:
            logger.info(f"Run {run_id} 在开始前已被取消，中途退出")
            return

        # 第一步：爬取 + 时间筛选 + 去重检查
        raw_articles = await scraper.fetch_all_sources(feeds)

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
        database.update_run(run_id, fetched_count=len(raw_articles))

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
            database.add_to_dedup(art["url"], art["title"])

        # 第五步：WxPusher 推送（enabled 时执行）
        await push.push_articles(filtered_articles)

        # 第六步：更新 run status = done
        database.update_run(run_id, status="done")
        logger.info(
            f"Run {run_id} 执行成功！原始抓取: {len(raw_articles)} 篇，AI筛选剩余: {len(filtered_articles)} 篇"
        )
    except Exception as e:
        logger.error(f"Run {run_id} 后台处理发生异常: {e}", exc_info=True)
        database.update_run(run_id, status="failed")


@app.post("/api/run/start")
@app.post("/run")
def start_run(background_tasks: BackgroundTasks):
    """启动一次爬取与 AI 处理流程（异步后台执行），立刻返回 run_id"""
    run_id = f"run_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
    feeds = config.get_feeds()
    enabled_feeds = [f for f in feeds if f.get("enabled", True) is not False]

    database.create_run(run_id, len(enabled_feeds))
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
