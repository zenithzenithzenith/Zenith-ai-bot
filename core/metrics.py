from prometheus_client import Counter, Histogram, Gauge

# 1. Total processed articles by tier and source
articles_processed = Counter(
    "articles_processed_total",
    "总处理文章数",
    ["tier", "source"]
)

# 2. LLM latency by model and stage (stage1 / stage2)
llm_latency = Histogram(
    "llm_request_duration_seconds",
    "LLM 请求耗时",
    ["model", "stage"],
    buckets=(1.0, 2.0, 5.0, 10.0, 15.0, 20.0, 30.0, 45.0, 60.0, 90.0, 120.0, float("inf"))
)

# 3. Active run sessions of the pipeline
active_runs = Gauge(
    "agent_active_runs",
    "当前活跃运行数"
)

# 4. Push failures by channel (e.g. WxPusherChannel, WebhookChannel, etc.)
push_failures = Counter(
    "push_failures_total",
    "推送失败次数",
    ["channel"]
)

# 5. Scraper latency per source
scraper_latency = Histogram(
    "scraper_fetch_duration_seconds",
    "信源抓取耗时",
    ["source"],
    buckets=(0.5, 1.0, 2.0, 3.0, 5.0, 8.0, 10.0, 15.0, 20.0, float("inf"))
)

# 6. Scraper fetch total count by source and status (success / failed)
scraper_fetch_total = Counter(
    "scraper_fetch_total",
    "抓取请求数",
    ["source", "status"]
)

# 7. LLM Token usage count by model, stage and type (prompt / completion)
llm_tokens = Counter(
    "llm_tokens_total",
    "LLM Token 消耗",
    ["model", "stage", "type"]
)
