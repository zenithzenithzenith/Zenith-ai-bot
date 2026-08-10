import json
import os
from dotenv import load_dotenv

BASE_DIR = os.path.dirname(os.path.abspath(__file__))

# 加载 .env 环境变量
env_file = os.path.join(BASE_DIR, ".env")
if os.path.exists(env_file):
    load_dotenv(env_file, override=True, encoding="utf-8")
else:
    load_dotenv(override=True, encoding="utf-8")


def get_llm_config() -> dict:
    """读取 LLM 相关配置"""
    api_key = os.getenv("LLM_API_KEY") or os.getenv("XIAOMI_API_KEY", "")
    base_url = os.getenv("LLM_BASE_URL") or os.getenv("XIAOMI_API_BASE", "")
    model = os.getenv("LLM_MODEL") or os.getenv("XIAOMI_MODEL", "")
    return {
        "api_key": api_key,
        "base_url": base_url,
        "model": model,
    }


def get_filter_config() -> dict:
    """读取文章筛选配置"""
    filter_file = os.path.join(BASE_DIR, "filter_config.json")
    data = {}
    if os.path.exists(filter_file):
        try:
            with open(filter_file, "r", encoding="utf-8") as f:
                data = json.load(f)
        except Exception:
            pass

    time_range_hours = data.get("time_range_hours")
    if time_range_hours is None:
        time_range_hours = data.get("max_article_age_hours")
    if time_range_hours is None:
        time_range_hours = int(os.getenv("MAX_ARTICLE_AGE_HOURS", "24"))
    else:
        time_range_hours = int(time_range_hours)

    exclude_rules = data.get("exclude_rules")
    if exclude_rules is None:
        exclude_rules = data.get("exclude_topics")
    if exclude_rules is None:
        raw_exclude = os.getenv("EXCLUDE_TOPICS", "")
        exclude_rules = [x.strip() for x in raw_exclude.split(",") if x.strip()]
    elif isinstance(exclude_rules, str):
        exclude_rules = [x.strip() for x in exclude_rules.split(",") if x.strip()]

    http_proxy = data.get("http_proxy") or os.getenv("HTTP_PROXY", "")

    return {
        "time_range_hours": time_range_hours,
        "exclude_rules": exclude_rules,
        "http_proxy": http_proxy,
        "t1_min": data.get("t1_min"),
        "t1_max": data.get("t1_max"),
        "t2_min": data.get("t2_min"),
        "t2_max": data.get("t2_max"),
    }


def get_feeds() -> list:
    """读取信源列表配置"""
    feeds_file = os.path.join(BASE_DIR, "feeds.json")
    if os.path.exists(feeds_file):
        try:
            with open(feeds_file, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass
    return []


def get_wxpusher_config() -> dict:
    """读取 WxPusher 消息推送配置"""
    app_token = os.getenv("WXPUSHER_APP_TOKEN") or os.getenv("WX_APP_TOKEN", "")
    uid = os.getenv("WXPUSHER_UID") or os.getenv("WX_UID", "")

    channels_file = os.path.join(BASE_DIR, "channels_config.json")
    if os.path.exists(channels_file):
        try:
            with open(channels_file, "r", encoding="utf-8") as f:
                ch_data = json.load(f)
                wx_cfg = ch_data.get("wxpusher", {}).get("config", {})
                if not app_token:
                    app_token = wx_cfg.get("app_token", "")
                if not uid:
                    uid = wx_cfg.get("uid", "")
        except Exception:
            pass

    return {
        "app_token": app_token,
        "uid": uid,
    }


def is_wxpusher_enabled() -> bool:
    """判断 WxPusher 是否启用"""
    env_val = os.getenv("WXPUSHER_ENABLED")
    if env_val is not None:
        return env_val.strip().lower() in ("true", "1", "yes")

    channels_file = os.path.join(BASE_DIR, "channels_config.json")
    if os.path.exists(channels_file):
        try:
            with open(channels_file, "r", encoding="utf-8") as f:
                ch_data = json.load(f)
                return bool(ch_data.get("wxpusher", {}).get("enabled", False))
        except Exception:
            pass
    return False
