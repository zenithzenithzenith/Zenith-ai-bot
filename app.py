import os
import json
import logging
from datetime import datetime
from fastapi import FastAPI, BackgroundTasks, HTTPException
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
    return JSONResponse(status_code=404, content={"message": "dashboard.html not found"})


@app.get("/api/status")
@app.get("/status")
def get_status():
    """返回服务状态"""
    return {"status": "ok", "db_ready": True}


@app.get("/api/stats")
def get_stats():
    """返回聚合统计数据指标"""
    return database.get_stats()


@app.get("/api/runs")
@app.get("/history")
def get_runs():
    """返回所有历史运行记录列表"""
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
    """返回某次运行筛选后的文章列表（tier 不为 null）"""
    run_info = database.get_run(run_id)
    if not run_info:
        raise HTTPException(status_code=404, detail="Run not found")
    return database.get_run_filtered_articles(run_id)


@app.get("/api/dedup")
@app.get("/dedup")
def get_dedup():
    """返回去重库全部内容"""
    return database.get_dedup_list()


@app.get("/api/feeds")
@app.get("/feeds")
def get_feeds_config():
    """返回信源列表配置（只读）"""
    return config.get_feeds()


@app.get("/api/filter-config")
@app.get("/config/filter")
def get_filter_config_route():
    """返回筛选规则配置（只读）"""
    return config.get_filter_config()


@app.get("/api/channels-config")
@app.get("/config/notification")
def get_channels_config_route():
    """返回推送渠道配置（只读，敏感字段脱敏）"""
    channels_file = os.path.join(BASE_DIR, "channels_config.json")
    ch_data = {}
    if os.path.exists(channels_file):
        try:
            with open(channels_file, "r", encoding="utf-8") as f:
                ch_data = json.load(f)
        except Exception:
            pass

    # 针对敏感字段进行脱敏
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


async def run_pipeline_task(run_id: str, feeds: list):
    """后台完整五步链路执行"""
    try:
        # 第一步：爬取 + 时间筛选 + 去重检查
        raw_articles = await scraper.fetch_all_sources(feeds)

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

        # 第三步：AI 剔除 + T1/T2 分档 + 摘要生成 + 更新 articles & runs 表
        filtered_articles = await ai_filter.run_ai_filter(raw_articles, run_id)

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
        logger.error(f"Run {run_id} 后台处理发生异常: {e}")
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
