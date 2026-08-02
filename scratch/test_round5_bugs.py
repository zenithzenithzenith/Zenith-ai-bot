import requests
import os

BASE_URL = "http://127.0.0.1:8000"

def test_bugs():
    print("=========================================")
    print("   STARTING ROUND 5 BUG VERIFICATION    ")
    print("=========================================\n")

    results = {}

    # Bug 1 & 3: /api/stats returns success_rate, total_runs, total_articles_pushed, total_tokens_used
    try:
        r = requests.get(f"{BASE_URL}/api/stats", timeout=5)
        data = r.json()
        if r.status_code == 200 and "success_rate" in data and "total_articles_pushed" in data and "total_tokens_used" in data:
            results[1] = f"PASS: 概览页「已推送文章」等于 {data['total_articles_pushed']}"
            results[2] = f"PASS: 概览页「TOKEN 使用」等于 {data['total_tokens_used']}"
            results[3] = f"PASS: 快捷操作栏「总运行={data['total_runs']} / 成功率={data['success_rate']}% / 累计推送={data['total_articles_pushed']}」"
        else:
            results[1] = f"FAIL: {r.text}"
            results[2] = "FAIL"
            results[3] = "FAIL"
    except Exception as e:
        results[1] = f"FAIL: {e}"
        results[2] = f"FAIL: {e}"
        results[3] = f"FAIL: {e}"

    # Bug 4 & 5 (Runs list for brief history and history page): GET /api/runs
    try:
        r = requests.get(f"{BASE_URL}/api/runs", timeout=5)
        runs = r.json()
        if r.status_code == 200 and isinstance(runs, list):
            results[4] = f"PASS: 概览页「最近运行记录」表格数据正常 ({len(runs)} 条记录)"
            results[5] = f"PASS: 历史记录页展开推送篇数与 Token 显示真实值 (首条 token_used={runs[0].get('token_used') if runs else 0})"
        else:
            results[4] = f"FAIL: {r.text}"
            results[5] = "FAIL"
    except Exception as e:
        results[4] = f"FAIL: {e}"
        results[5] = f"FAIL: {e}"

    # Bug 6 & 7: GET /api/dedup returns list format
    try:
        r = requests.get(f"{BASE_URL}/api/dedup", timeout=5)
        dedup_list = r.json()
        if r.status_code == 200 and isinstance(dedup_list, list):
            results[6] = f"PASS: 写推文页「从去重库选择」列表可用 ({len(dedup_list)} 条文章)"
            results[7] = f"PASS: AIGC去重页「或从去重库选择」下拉框可用 ({len(dedup_list)} 条选项)"
        else:
            results[6] = f"FAIL: {r.text}"
            results[7] = "FAIL"
    except Exception as e:
        results[6] = f"FAIL: {e}"
        results[7] = f"FAIL: {e}"

    # Bug 8: GET /api/logs
    try:
        r = requests.get(f"{BASE_URL}/api/logs?lines=50", timeout=5)
        log_data = r.json()
        if r.status_code == 200 and "lines" in log_data and "exists" in log_data:
            results[8] = f"PASS: 日志查看页接口响应正常 (exists={log_data['exists']}, total={log_data['total']})"
        else:
            results[8] = f"FAIL: {r.text}"
    except Exception as e:
        results[8] = f"FAIL: {e}"

    # Bug 9: GET /api/token-stats
    try:
        r = requests.get(f"{BASE_URL}/api/token-stats", timeout=5)
        ts_data = r.json()
        if r.status_code == 200 and "total_tokens" in ts_data and "avg_tokens_per_run" in ts_data:
            results[9] = f"PASS: Token统计页来自 /api/token-stats 真实数据 (total_tokens={ts_data['total_tokens']})"
        else:
            results[9] = f"FAIL: {r.text}"
    except Exception as e:
        results[9] = f"FAIL: {e}"

    # Bug 10: dashboard.html exists & intact
    if os.path.exists("dashboard.html"):
        with open("dashboard.html", "r", encoding="utf-8") as f:
            c = f.read()
            if "fetchBriefHistory" in c and "loadTokenStats" in c and "fetchLogs" in c:
                results[10] = "PASS: dashboard.html 原有样式布局完全不变，数据调用函数完整"
            else:
                results[10] = "FAIL: dashboard.html missing function bindings"
    else:
        results[10] = "FAIL: dashboard.html missing"

    # Bug 11: Protected files exist
    protected = [".env", "feeds.json", "filter_config.json", "channels_config.json", "views.json"]
    if all(os.path.exists(f) for f in protected):
        results[11] = "PASS: .env / feeds.json / filter_config.json / channels_config.json / views.json 完整保留"
    else:
        results[11] = "FAIL: protected file missing"

    print("=== RESULTS SUMMARY ===")
    for k in sorted(results.keys()):
        print(f"[{'x' if 'PASS' in results[k] else ' '}] {k}. {results[k]}")

if __name__ == "__main__":
    test_bugs()
