# Zenith AI News Bot

一个本地运行的 AI 新闻采集和筛选工具。管理 RSS 订阅，定时抓取新闻，用大模型筛选和整理条目，在控制台查看结果，也可以通过 WxPusher 接收推送。

## 快速开始

在 Windows 上建议使用 Python 3.12。在仓库根目录打开 PowerShell。

```powershell
py -3.12 -m venv .venv
$python = '.\.venv\Scripts\python.exe'
& $python -m pip install -r requirements.txt
& $python -m uvicorn app:app --host 127.0.0.1 --port 8000
```

打开 [本机控制台](http://127.0.0.1:8000)。第一次启动会根据 `.env.example` 生成 `.env`，并初始化 SQLite 数据库。也可以用 `& $python main.py` 启动 Windows 桌面窗口。

新数据库的账号注册需要激活码。维护者可以在另一个 PowerShell 窗口从仓库根目录生成一个本地激活码，再到登录页注册。

```powershell
& .\.venv\Scripts\python.exe -c "import database; from gen_activation import generate_code; database.init_db(); code=generate_code(); database.create_activation_code(code); print(code)"
```

## 配置与运行

1. 在控制台的「系统设置」中填写模型地址、模型名和 API Key，也可以在本地 `.env` 中配置 `XIAOMI_API_BASE`、`XIAOMI_MODEL` 和 `XIAOMI_API_KEY`。
2. 在控制台按需启用订阅源和调整筛选条件，手动运行一次，确认结果后再设置定时任务。
3. 需要微信推送时，在系统设置中开启 WxPusher 并提供 App Token 和 UID。只在控制台查看结果时可以留空。

`ai_news_bot.db` 存储账号、运行历史、文章和去重记录。`.env` 保存本机配置和密钥。这两个文件和运行日志都留在本地。

## 代码入口

| 文件 | 用途 |
| --- | --- |
| [`app.py`](app.py) | FastAPI 控制台、任务调度和 HTTP 接口 |
| [`scraper.py`](scraper.py)、[`feed_discovery.py`](feed_discovery.py) | 新闻采集与订阅源发现 |
| [`ai_filter.py`](ai_filter.py)、[`database.py`](database.py) | 模型筛选、运行记录与去重 |
| [`feeds.json`](feeds.json)、[`feed_groups.json`](feed_groups.json) | 订阅源和分组配置 |
| [`push.py`](push.py) | WxPusher 推送 |

对接其他工具时，可用 `POST /api/run/start` 启动采集，用 `GET /api/run/{run_id}/status` 查询进度，再用 `GET /api/runs/{run_id}/articles` 读取结果。控制台接口受应用的登录检查约束。
