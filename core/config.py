from pydantic_settings import BaseSettings, SettingsConfigDict
from pydantic import Field, field_validator, AliasChoices
import os
import json
import logging

class AppSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env", env_file_encoding="utf-8",
        extra="ignore", validate_default=True
    )
    
    # 1. 运行阀门参数
    max_article_age_hours: int = Field(default=24, validation_alias=AliasChoices("max_article_age_hours", "time_window_hours"), ge=1, le=168)
    max_articles: int = Field(default=150, ge=1, le=1000)
    max_articles_per_source: int = Field(default=3, ge=1, le=100)
    max_output_articles: int = Field(default=5, ge=1, le=10, validation_alias=AliasChoices("max_output_articles", "raw_max_output"))

    # T1/T2 分级数量控制
    t1_min: int = Field(default=1, validation_alias=AliasChoices("t1_min", "t1_min_count"))
    t1_max: int = Field(default=5, validation_alias=AliasChoices("t1_max", "t1_max_count"))
    t2_min: int = Field(default=3, validation_alias=AliasChoices("t2_min", "t2_min_count"))
    t2_max: int = Field(default=10, validation_alias=AliasChoices("t2_max", "t2_max_count"))
    
    # 2. 小米 mimo API 配置
    xiaomi_api_key: str = Field(default="")
    xiaomi_api_base: str = Field(default="https://token-plan-cn.xiaomimimo.com/v1")
    xiaomi_model: str = Field(default="MiMo-VL-7B-RL")

    # 2b. 备用 LLM 配置
    fallback_llm_base: str = Field(default="")
    fallback_llm_key: str = Field(default="")
    fallback_llm_model: str = Field(default="")

    # 2c. 新型多 LLM 路由配置
    llm_provider: str = Field(default="xiaomi", validation_alias=AliasChoices("llm_provider", "LLM_PROVIDER"))
    ollama_model: str = Field(default="qwen2.5:7b", validation_alias=AliasChoices("ollama_model", "OLLAMA_MODEL"))
    
    # 3. WxPusher 推送配置
    wx_app_token: str = Field(default="")
    wx_uid: str = Field(default="")
    wxpusher_enabled: bool = Field(default=True)
    
    # 4. 全局网络代理配置
    http_proxy: str = Field(default="")
    
    # 5. 偏好过滤
    interest_focus: str = Field(default="大模型架构与迭代,推理优化,多模态,智能体框架,重大开源项目发布")
    exclude_topics: str = Field(default="营销软文,无实质内容的融资公告,重复转载,产品价格调整")
    custom_t1_rule: str = Field(default="")
    custom_t2_rule: str = Field(default="")
    custom_s1_prompt: str = Field(default="")
    custom_s2_prompt: str = Field(default="")
    filter_preferences: str = Field(default="", validation_alias=AliasChoices("filter_preferences", "FILTER_PREFERENCES"))

    # UPGRADE-04: 语义去重（基于标题向量相似度，避免同事件多次推送）
    # 阈值说明：bge-small-zh-v1.5 实测同事件标题相似度约 0.85-0.90，无关事件约 0.50-0.60。
    # 0.82 能稳定命中同事件且不误杀无关事件；如漏检可下调至 0.78，如误杀可上调至 0.85。
    semantic_dedup_enabled: bool = Field(default=True, validation_alias=AliasChoices("semantic_dedup_enabled", "SEMANTIC_DEDUP_ENABLED"))
    semantic_dedup_threshold: float = Field(default=0.82, validation_alias=AliasChoices("semantic_dedup_threshold", "SEMANTIC_DEDUP_THRESHOLD"))
    semantic_dedup_model: str = Field(default="BAAI/bge-small-zh-v1.5", validation_alias=AliasChoices("semantic_dedup_model", "SEMANTIC_DEDUP_MODEL"))

    # 6. 其他配置
    allow_no_time_articles: bool = Field(default=False)
    skill_dir: str = Field(default="")
    tencent_secret_id: str = Field(default="")
    tencent_secret_key: str = Field(default="")
    
    # 邮箱与 ServerChan 推送
    smtp_host: str = Field(default="")
    smtp_port: str = Field(default="465")
    smtp_user: str = Field(default="")
    smtp_pass: str = Field(default="")
    smtp_to: str = Field(default="")
    serverchan_key: str = Field(default="")
    
    # Webhook
    webhook_url: str = Field(default="")
    webhook_type: str = Field(default="feishu")
    webhook_secret: str = Field(default="")

    # Scheduler 与运行管理
    schedule_cron: str = Field(default="0 8,20 * * *")
    schedule_enabled: bool = Field(default=True)
    agent_api_token: str = Field(default="")
    cors_origins: str = Field(default="http://localhost:8765,http://127.0.0.1:8765")
    log_level: str = Field(default="INFO")
    run_history_archive_days: int = Field(default=30)
    run_history_max_entries: int = Field(default=200)
    agent_port: int = Field(default=8765)
    niutrans_api_key: str = Field(default="")

    # RSSHub 与内建 feeds 静态列表
    rsshub_instances: list[str] = Field(default=[
        "https://rsshub.rssforever.com",
        "https://hub.slarker.me",
        "https://rsshub.pseudoyu.com",
        "https://rsshub.rss.tips",
        "https://rsshub.ktachibana.party",
        "https://rss.owo.nz"
    ])
    
    feeds: list[dict] = Field(default=[
        {"name": "OpenAI Official Blog", "type": "rss", "url": "https://openai.com/news/rss.xml", "enabled": False},
        {"name": "Anthropic News", "type": "rsshub", "route": "/anthropic/news", "enabled": False},
        {"name": "Anthropic Engineering", "type": "rsshub", "route": "/anthropic/engineering", "enabled": False},
        {"name": "Google AI Blog", "type": "rss", "url": "https://blog.google/technology/ai/rss/", "enabled": False},
        {"name": "Google DeepMind Blog", "type": "rsshub", "route": "/deepmind/blog", "enabled": False},
        {"name": "Ollama Releases", "type": "atom", "url": "https://github.com/ollama/ollama/releases.atom", "enabled": False},
        {"name": "llama.cpp Releases", "type": "atom", "url": "https://github.com/ggerganov/llama.cpp/releases.atom", "enabled": False},
        {"name": "Hugging Face Blog", "type": "rss", "url": "https://huggingface.co/blog/feed.xml", "enabled": False},
        {"name": "Hugging Face Daily Papers", "type": "rsshub", "route": "/huggingface/daily-papers", "enabled": False},
        {"name": "Microsoft Azure AI Blog", "type": "rss", "url": "https://azure.microsoft.com/en-us/blog/feed/", "enabled": False},
        {"name": "Meta AI Blog", "type": "rsshub", "route": "/meta/research/blog", "enabled": False},
        {"name": "Mistral AI Blog", "type": "rsshub", "route": "/mistral/news", "enabled": False},
        {"name": "NVIDIA AI Blog", "type": "rss", "url": "https://blogs.nvidia.com/feed/", "enabled": False},
        {"name": "AWS Machine Learning Blog", "type": "rss", "url": "https://aws.amazon.com/blogs/machine-learning/feed/", "enabled": False}
    ])

    @field_validator("max_article_age_hours")
    @classmethod
    def clamp_age(cls, v): return max(1, min(168, v))

    @field_validator("max_output_articles")
    @classmethod
    def clamp_output(cls, v): return max(1, min(10, v))

    def load_feeds(self) -> list:
        """从 feeds.json 加载信源配置，支持运行时热重载"""
        base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        feeds_file = os.path.join(base_dir, "feeds.json")
        try:
            with open(feeds_file, 'r', encoding='utf-8') as f:
                all_feeds = json.load(f)
            # 只返回 enabled=True 的信源（严格判断，默认 False）
            active = [fd for fd in all_feeds if fd.get("enabled") is True]
            logging.info(f"已从 feeds.json 加载 {len(active)} 个激活信源（共 {len(all_feeds)} 个）")
            return active
        except FileNotFoundError:
            logging.warning("feeds.json 不存在，将使用内置默认 FEEDS 列表")
            return [fd for fd in self.feeds if fd.get("enabled") is True]
        except Exception as e:
            logging.error(f"加载 feeds.json 失败: {e}，降级使用内置列表")
            return [fd for fd in self.feeds if fd.get("enabled") is True]

from pydantic import ValidationError

import re

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def load_filter_preferences_from_file() -> str:
    cfg_path = os.path.join(BASE_DIR, "filter_config.json")
    if not os.path.exists(cfg_path):
        return ""
    try:
        with open(cfg_path, "r", encoding="utf-8") as f:
            data = json.load(f)
        # 支持多种字段名称：字符串或列表均兼容
        prefs = data.get("filter_preferences") or data.get("preferences") or ""
        if isinstance(prefs, list):
            return "\n".join(str(p).strip() for p in prefs if str(p).strip())
        return str(prefs).strip()
    except Exception as e:
        logging.warning(f"加载 filter_config.json 失败: {e}")
        return ""


def safe_parse_json(text: str) -> dict:
    text = text.strip()
    # 剥离 Markdown 代码块包裹
    match = re.search(r"```(?:json)?\s*([\s\S]+?)\s*```", text)
    if match:
        text = match.group(1).strip()
    # 提取第一个 {...} 块
    brace_match = re.search(r"\{[\s\S]+\}", text)
    if brace_match:
        text = brace_match.group(0)
    try:
        return json.loads(text)
    except Exception:
        return {"keep": False, "reason": f"LLM返回格式无效: {text[:100]}", "score": 0}


# 全局单例 + 信号重载
_settings: AppSettings = None

def get_settings() -> AppSettings:
    global _settings
    if _settings is None:
        try:
            _settings = AppSettings()
        except ValidationError as e:
            # Check if it's missing or empty XIAOMI_API_KEY
            missing_fields = []
            for err in e.errors():
                loc = err.get("loc", [])
                if loc:
                    missing_fields.append(str(loc[0]))
            if "xiaomi_api_key" in missing_fields:
                raise ValueError(
                    "缺少 XIAOMI_API_KEY。\n"
                    "首次使用请运行: python setup_wizard.py\n"
                    "或手动复制 .env.example 为 .env 并填写配置。"
                ) from e
            raise e
    file_prefs = load_filter_preferences_from_file()
    if file_prefs:
        _settings.filter_preferences = file_prefs
    return _settings

def reload_settings():
    global _settings
    try:
        _settings = AppSettings()
    except ValidationError as e:
        missing_fields = []
        for err in e.errors():
            loc = err.get("loc", [])
            if loc:
                missing_fields.append(str(loc[0]))
        if "xiaomi_api_key" in missing_fields:
            raise ValueError(
                "缺少 XIAOMI_API_KEY。\n"
                "首次使用请运行: python setup_wizard.py\n"
                "或手动复制 .env.example 为 .env 并填写配置。"
            ) from e
        raise e
    file_prefs = load_filter_preferences_from_file()
    if file_prefs:
        _settings.filter_preferences = file_prefs
    logging.info("配置已热重载")


def save_env_updates(updates: dict):
    """原子且文件锁保护地将更新写入 .env 文件"""
    from filelock import FileLock
    # 确定 .env 路径（根目录下的 .env）
    base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    env_file = os.path.join(base_dir, ".env")
    lock_file = env_file + ".lock"
    
    with FileLock(lock_file):
        lines = []
        if os.path.exists(env_file):
            with open(env_file, "r", encoding="utf-8") as f:
                lines = f.readlines()
                
        updates_upper = {k.upper(): str(v) for k, v in updates.items()}
        new_lines = []
        processed_keys = set()
        
        for line in lines:
            stripped = line.strip()
            if stripped and not stripped.startswith("#") and "=" in stripped:
                k, v = stripped.split("=", 1)
                k_upper = k.strip().upper()
                if k_upper in updates_upper:
                    val = updates_upper[k_upper].replace('\n', '').replace('\r', '').replace('\x00', '')
                    new_lines.append(f"{k.strip()}={val}\n")
                    processed_keys.add(k_upper)
                else:
                    new_lines.append(line)
            else:
                new_lines.append(line)
                
        for k, v in updates_upper.items():
            if k not in processed_keys:
                val = str(v).replace('\n', '').replace('\r', '').replace('\x00', '')
                new_lines.append(f"{k}={val}\n")
                
        tmp = env_file + ".tmp"
        try:
            with open(tmp, "w", encoding="utf-8") as f:
                f.writelines(new_lines)
            os.replace(tmp, env_file)
        except Exception as e:
            logging.error(f"Failed to write .env file: {e}")
