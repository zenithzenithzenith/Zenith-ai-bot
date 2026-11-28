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


_KNOWN_PROVIDERS = (
    "openai/", "anthropic/", "azure/", "ollama/", "gemini/",
    "cohere/", "mistral/", "deepseek/", "groq/", "huggingface/",
    "vertex_ai/", "bedrock/", "ai21/", "nlp_cloud/", "replicate/",
    "together_ai/", "sagemaker/", "cloudflare/", "ollama_chat/",
)


def normalize_base_url(base_url: str) -> str:
    """规范化 OpenAI 兼容 API Base URL：去除空白、末尾斜杠及误粘贴的 /chat/completions"""
    url = (base_url or "").strip().rstrip("/")
    if url.endswith("/chat/completions"):
        url = url[: -len("/chat/completions")].rstrip("/")
    return url


def _ensure_local_no_proxy(base_url: str):
    """本地 LLM 端点（localhost / 127.0.0.1）自动加入 NO_PROXY，避免被系统代理劫持"""
    if not base_url:
        return
    lower = base_url.lower()
    if "://127.0.0.1" in lower or "://localhost" in lower or "://[::1]" in lower:
        for env_key in ("NO_PROXY", "no_proxy"):
            cur = os.environ.get(env_key, "")
            parts = [p.strip() for p in cur.split(",") if p.strip()]
            for host in ("127.0.0.1", "localhost"):
                if host not in parts:
                    parts.append(host)
            os.environ[env_key] = ",".join(parts)


def get_llm_config() -> dict:
    """读取 LLM 相关配置（LLM_* 显式配置时不与旧 XIAOMI_* 串台）"""
    raw_base = os.getenv("LLM_BASE_URL")
    raw_model = os.getenv("LLM_MODEL")
    raw_key = os.getenv("LLM_API_KEY")

    base_url = normalize_base_url(raw_base if raw_base is not None else os.getenv("XIAOMI_API_BASE", ""))
    model = (raw_model if raw_model is not None else os.getenv("XIAOMI_MODEL", "")).strip()

    if raw_key is not None:
        api_key = raw_key.strip()
    elif raw_base is not None or raw_model is not None:
        # 已配置过 LLM_* 但未设置 LLM_API_KEY（如本地无鉴权接口），避免串台使用 XIAOMI_API_KEY
        api_key = ""
    else:
        api_key = os.getenv("XIAOMI_API_KEY", "").strip()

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
    llm = get_llm_config()
    model_name = llm.get("model") or ""
    if not model_name.strip():
        return "openai/mimo-v2.5"
    if any(model_name.startswith(p) for p in _KNOWN_PROVIDERS):
        return model_name
    return f"openai/{model_name}"


def build_litellm_kwargs(override_cfg: dict | None = None) -> dict:
    """构造传给 litellm.completion / acompletion 的统一参数字典。

    当配置了自定义 base_url（OpenAI 兼容接口）时，强制走 custom_llm_provider="openai"
    并保留原始模型名，避免含 "/" 的模型名被 litellm 误判为其他协议。
    """
    cfg = override_cfg if override_cfg is not None else get_llm_config()
    model = (cfg.get("model") or "").strip() or "mimo-v2.5"
    base_url = normalize_base_url(cfg.get("base_url", ""))
    api_key = (cfg.get("api_key") or "").strip()

    if base_url:
        _ensure_local_no_proxy(base_url)
        return {
            "model": model,
            "custom_llm_provider": "openai",
            "api_base": base_url,
            "api_key": api_key or "sk-no-key",
        }

    if not api_key:
        raise ValueError("LLM API Key 未配置，请在控制台「系统设置」->「大模型 API 配置」中填写")

    if any(model.startswith(p) for p in _KNOWN_PROVIDERS):
        return {
            "model": model,
            "api_key": api_key,
        }

    return {
        "model": model,
        "custom_llm_provider": "openai",
        "api_key": api_key,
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
