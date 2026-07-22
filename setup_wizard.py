#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
setup_wizard.py — AI 新闻机器人首次配置向导
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
首次运行时，通过交互式问答引导用户完成 .env 文件配置。

用法:
    python setup_wizard.py
"""

import os
import sys

# ─── 颜色与样式（兼容无 ANSI 终端） ───────────────────────────────────────────
def _supports_color() -> bool:
    """判断当前终端是否支持 ANSI 颜色。"""
    if sys.platform == "win32":
        try:
            import ctypes
            kernel32 = ctypes.windll.kernel32  # type: ignore[attr-defined]
            # 开启 ENABLE_VIRTUAL_TERMINAL_PROCESSING (0x0004)
            kernel32.SetConsoleMode(kernel32.GetStdHandle(-11), 7)
            return True
        except Exception:
            return False
    return hasattr(sys.stdout, "isatty") and sys.stdout.isatty()


USE_COLOR = _supports_color()


def _c(text: str, code: str) -> str:
    return f"\033[{code}m{text}\033[0m" if USE_COLOR else text


def green(t: str) -> str:  return _c(t, "32")
def yellow(t: str) -> str: return _c(t, "33")
def cyan(t: str) -> str:   return _c(t, "36")
def bold(t: str) -> str:   return _c(t, "1")
def red(t: str) -> str:    return _c(t, "31")


# ─── 辅助函数 ─────────────────────────────────────────────────────────────────
def _ask(prompt: str, default: str = "") -> str:
    """
    打印带默认值的提示，并读取用户输入。
    若用户直接回车，返回 default（不显示默认值的敏感场景请传 default=""）。
    """
    hint = f" [{default}]" if default else ""
    try:
        value = input(f"  {cyan('→')} {prompt}{hint}: ").strip()
    except (EOFError, KeyboardInterrupt):
        print()
        print(yellow("\n⚠️  已中止配置向导，.env 文件未写入。"))
        sys.exit(0)
    return value if value else default


def _ask_yes_no(prompt: str, default: bool = False) -> bool:
    """询问 y/n 问题，返回 bool。"""
    hint = "(Y/n)" if default else "(y/N)"
    try:
        raw = input(f"  {cyan('→')} {prompt} {hint}: ").strip().lower()
    except (EOFError, KeyboardInterrupt):
        print()
        print(yellow("\n⚠️  已中止配置向导，.env 文件未写入。"))
        sys.exit(0)
    if raw in ("y", "yes"):
        return True
    if raw in ("n", "no"):
        return False
    return default  # 直接回车使用默认值


def _divider(char: str = "─", width: int = 56) -> None:
    print(cyan(char * width))


# ─── 主向导逻辑 ───────────────────────────────────────────────────────────────
def run_wizard(env_path: str) -> None:
    """
    交互式引导用户填写各配置项，最终将结果写入 env_path (.env 文件)。
    """
    print()
    _divider("═")
    print(bold("  🤖  AI 新闻机器人 — 首次配置向导"))
    _divider("═")
    print("  本向导将帮助您生成 .env 配置文件。")
    print("  所有配置项均可在生成后手动编辑。")
    print()

    config: dict[str, str] = {}

    # ── 第 1 步：小米 mimo API Key ────────────────────────────────────────────
    _divider()
    print(bold("  第 1 步：小米 mimo 大模型 API Key（必填）"))
    _divider()
    print("  获取地址：https://token-plan-cn.xiaomimimo.com/")
    print("  登录后在「个人中心 → API 密钥」页面创建密钥。")
    print()
    xiaomi_key = ""
    while not xiaomi_key:
        xiaomi_key = _ask("请输入小米 mimo API Key")
        if not xiaomi_key:
            print(red("  ✗ API Key 不能为空，请重新输入。"))
    config["XIAOMI_API_KEY"] = xiaomi_key

    # API Base 和 Model 使用默认值，可跳过
    print()
    print(f"  {yellow('提示')}：API Base 默认为 https://token-plan-cn.xiaomimimo.com/v1")
    custom_base = _ask("如需自定义 API Base，请输入（直接回车使用默认值）")
    config["XIAOMI_API_BASE"] = custom_base if custom_base else "https://token-plan-cn.xiaomimimo.com/v1"
    config["XIAOMI_MODEL"] = "MiMo-VL-7B-RL"

    print()

    # ── 第 2 步：WxPusher 推送配置（可选） ───────────────────────────────────
    _divider()
    print(bold("  第 2 步：WxPusher 微信推送（可选）"))
    _divider()
    print("  WxPusher 可将生成的新闻推送到您的微信。")
    print("  获取地址：https://wxpusher.zjiecode.com/")
    print()
    use_wxpusher = _ask_yes_no("是否启用 WxPusher 推送", default=False)

    if use_wxpusher:
        config["WXPUSHER_ENABLED"] = "true"
        print()
        wx_token = ""
        while not wx_token:
            wx_token = _ask("请输入 WxPusher App Token（AT_开头）")
            if not wx_token:
                print(red("  ✗ App Token 不能为空，请重新输入。"))
        config["WX_APP_TOKEN"] = wx_token

        print()
        wx_uid = ""
        while not wx_uid:
            wx_uid = _ask("请输入 WxPusher UID（UID_开头）")
            if not wx_uid:
                print(red("  ✗ UID 不能为空，请重新输入。"))
        config["WX_UID"] = wx_uid
    else:
        config["WXPUSHER_ENABLED"] = "false"
        config["WX_APP_TOKEN"] = ""
        config["WX_UID"] = ""

    print()

    # ── 第 3 步：HTTP 代理（可选） ───────────────────────────────────────────
    _divider()
    print(bold("  第 3 步：网络代理配置（可选）"))
    _divider()
    print("  若您在中国大陆访问外网受限，可配置本地代理（如 Clash/V2Ray）。")
    print("  常见代理地址示例：http://127.0.0.1:7890")
    print()
    use_proxy = _ask_yes_no("是否配置 HTTP 代理", default=False)

    if use_proxy:
        proxy = _ask("请输入代理地址（格式：http://host:port）",
                     default="http://127.0.0.1:7890")
        config["HTTP_PROXY"] = proxy
        config["HTTPS_PROXY"] = proxy
    else:
        config["HTTP_PROXY"] = ""
        config["HTTPS_PROXY"] = ""

    print()

    # ── 第 4 步：其他可选配置（使用默认值） ─────────────────────────────────
    _divider()
    print(bold("  第 4 步：其他配置（使用推荐默认值）"))
    _divider()
    print("  以下配置将使用推荐默认值，可在生成的 .env 文件中手动调整。")
    print()

    defaults: dict[str, str] = {
        "MAX_ARTICLE_AGE_HOURS": "24",
        "MAX_ARTICLES":          "150",
        "MAX_ARTICLES_PER_SOURCE": "3",
        "MAX_OUTPUT_ARTICLES":   "10",
        "ALLOW_NO_TIME_ARTICLES": "false",
        "RUN_HISTORY_MAX_ENTRIES": "200",
        "RUN_HISTORY_ARCHIVE_DAYS": "30",
        "LOG_LEVEL":             "INFO",
        "WEBHOOK_SECRET":        "",
        "SKILL_DIR":             "",
        "T1_MIN_COUNT":          "1",
        "T1_MAX_COUNT":          "5",
        "T2_MIN_COUNT":          "3",
        "T2_MAX_COUNT":          "10",
        "CUSTOM_T1_RULE":        "",
        "CUSTOM_T2_RULE":        "",
    }
    for k, v in defaults.items():
        display = v if v else "(空)"
        print(f"    {k} = {yellow(display)}")

    print()

    # ── 写入 .env 文件 ────────────────────────────────────────────────────────
    _divider()
    print(bold("  正在写入 .env 配置文件..."))
    _divider()

    lines = [
        "# ============================================================",
        "# AI 新闻机器人 .env 配置文件（由 setup_wizard.py 自动生成）",
        "# ============================================================",
        "# 提示：修改此文件后重新运行脚本即可生效。",
        "",
        "# ── 1. 小米 mimo API 大模型配置 ──────────────────────────────",
        f"XIAOMI_API_KEY={config['XIAOMI_API_KEY']}",
        f"XIAOMI_API_BASE={config['XIAOMI_API_BASE']}",
        f"XIAOMI_MODEL={config['XIAOMI_MODEL']}",
        "",
        "# ── 2. WxPusher 微信推送配置 ─────────────────────────────────",
        f"WXPUSHER_ENABLED={config['WXPUSHER_ENABLED']}",
        f"WX_APP_TOKEN={config['WX_APP_TOKEN']}",
        f"WX_UID={config['WX_UID']}",
        "",
        "# ── 3. 网络代理配置（留空表示不使用代理） ────────────────────",
        f"HTTP_PROXY={config['HTTP_PROXY']}",
        f"HTTPS_PROXY={config['HTTPS_PROXY']}",
        "",
        "# ── 4. 运行参数 ───────────────────────────────────────────────",
        f"MAX_ARTICLE_AGE_HOURS={defaults['MAX_ARTICLE_AGE_HOURS']}",
        f"MAX_ARTICLES={defaults['MAX_ARTICLES']}",
        f"MAX_ARTICLES_PER_SOURCE={defaults['MAX_ARTICLES_PER_SOURCE']}",
        f"MAX_OUTPUT_ARTICLES={defaults['MAX_OUTPUT_ARTICLES']}",
        f"ALLOW_NO_TIME_ARTICLES={defaults['ALLOW_NO_TIME_ARTICLES']}",
        "",
        "# ── 5. 筛选偏好 ───────────────────────────────────────────────",
        f"T1_MIN_COUNT={defaults['T1_MIN_COUNT']}",
        f"T1_MAX_COUNT={defaults['T1_MAX_COUNT']}",
        f"T2_MIN_COUNT={defaults['T2_MIN_COUNT']}",
        f"T2_MAX_COUNT={defaults['T2_MAX_COUNT']}",
        f"CUSTOM_T1_RULE={defaults['CUSTOM_T1_RULE']}",
        f"CUSTOM_T2_RULE={defaults['CUSTOM_T2_RULE']}",
        "",
        "# ── 6. Webhook 签名验证（留空则跳过验证，仅适合内网） ────────",
        f"WEBHOOK_SECRET={defaults['WEBHOOK_SECRET']}",
        "",
        "# ── 7. Skill 框架目录（可选，留空不使用） ────────────────────",
        f"SKILL_DIR={defaults['SKILL_DIR']}",
        "",
        "# ── 8. 历史记录与日志配置 ─────────────────────────────────────",
        f"RUN_HISTORY_MAX_ENTRIES={defaults['RUN_HISTORY_MAX_ENTRIES']}",
        f"RUN_HISTORY_ARCHIVE_DAYS={defaults['RUN_HISTORY_ARCHIVE_DAYS']}",
        f"LOG_LEVEL={defaults['LOG_LEVEL']}",
        "",
    ]

    try:
        with open(env_path, "w", encoding="utf-8") as f:
            f.write("\n".join(lines))
    except OSError as e:
        print(red(f"  ✗ 写入失败：{e}"))
        sys.exit(1)

    print()
    print(green("  ✅ 配置完成！.env 文件已写入：") + f" {env_path}")
    print()
    print(f"  {yellow('下一步：')}")
    print("    • 运行主机器人工作流：  python ai_news_bot.py")
    print("    • 启动 Web 管理服务器：  python agent.py")
    print("    • 或双击 run.bat / AAAstart_server.bat 一键启动")
    print()
    _divider("═")
    print()


# ─── 入口 ─────────────────────────────────────────────────────────────────────
def main() -> None:
    # 定位 .env 文件与脚本同目录
    script_dir = os.path.dirname(os.path.abspath(__file__))
    env_path = os.path.join(script_dir, ".env")

    # 若已存在 .env，询问是否覆盖
    if os.path.exists(env_path):
        print()
        print(yellow(f"  ⚠️  检测到已存在 .env 文件：{env_path}"))
        overwrite = _ask_yes_no("是否重新配置并覆盖现有文件", default=False)
        if not overwrite:
            print(green("  ✅ 已保留现有配置，退出向导。"))
            print()
            sys.exit(0)

    run_wizard(env_path)


if __name__ == "__main__":
    main()
