import json
import os
import sys
from dotenv import load_dotenv

# PyInstaller 打包后指向 exe 所在目录，开发时指向源码目录
if getattr(sys, 'frozen', False):
    BASE_DIR = os.path.dirname(sys.executable)
else:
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


def get_llm_model_for_litellm() -> str:
    """返回 litellm 可用的完整模型名，统一前缀逻辑。

    - 已知 litellm provider 前缀（如 openai/、anthropic/、ollama/）→ 原样返回
    - 其他含 / 的模型名（如 Qwen/Qwen2.5-72B）→ 补 openai/ 前缀（OpenAI 兼容调用）
    - 不含前缀（如 deepseek-chat、moonshot-v1-8k）→ 按 OpenAI 兼容格式拼 openai/
    - 空/缺省 → 回退到 mimo-v2.5
    """
    _KNOWN_PROVIDERS = (
        "openai/", "anthropic/", "azure/", "ollama/", "gemini/",
        "cohere/", "mistral/", "deepseek/", "groq/", "huggingface/",
        "vertex_ai/", "bedrock/", "ai21/", "nlp_cloud/", "replicate/",
        "together_ai/", "sagemaker/", "cloudflare/", "ollama_chat/",
    )
    llm = get_llm_config()
    model_name = llm.get("model") or ""
    if not model_name.strip():
        return "openai/mimo-v2.5"
    if any(model_name.startswith(p) for p in _KNOWN_PROVIDERS):
        return model_name
    return f"openai/{model_name}"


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
        # ── 以下为 Dashboard 回显 + pipeline 使用 ──
        "interest_focus": data.get("interest_focus", ""),
        "exclude_topics": ", ".join(exclude_rules) if isinstance(exclude_rules, list) else str(exclude_rules or ""),
        "custom_t1_rule": data.get("custom_t1_rule", ""),
        "custom_t2_rule": data.get("custom_t2_rule", ""),
        "max_article_age_hours": data.get("max_article_age_hours", time_range_hours),
        "allow_no_time_articles": data.get("allow_no_time_articles", False),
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
    """判断 WxPusher 是否启用（JSON 配置优先，env 仅作兜底）"""
    # 1. 先查 JSON 配置文件（UI 保存的值优先）
    channels_file = os.path.join(BASE_DIR, "channels_config.json")
    if os.path.exists(channels_file):
        try:
            with open(channels_file, "r", encoding="utf-8") as f:
                ch_data = json.load(f)
                json_enabled = ch_data.get("wxpusher", {}).get("enabled", None)
                if json_enabled is not None:
                    return bool(json_enabled)
        except Exception:
            pass

    # 2. JSON 没有明确配置时，回退到 env 变量
    env_val = os.getenv("WXPUSHER_ENABLED")
    if env_val is not None:
        return env_val.strip().lower() in ("true", "1", "yes")

    return False
