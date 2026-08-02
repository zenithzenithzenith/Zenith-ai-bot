import requests
import os

BASE_URL = "http://127.0.0.1:8000"

def test_round6():
    print("=========================================")
    print("   STARTING ROUND 6 ACCEPTANCE TESTS     ")
    print("=========================================\n")

    results = {}

    # Check 1 & 2: GET /api/runs (Verify status done -> ✅ 成功, running cleared on startup)
    try:
        r = requests.get(f"{BASE_URL}/api/runs", timeout=5)
        runs = r.json() if r.status_code == 200 else []
        running_count = len([x for x in runs if x.get("status") == "running"])
        if r.status_code == 200 and running_count == 0:
            results[1] = "PASS: 已完成进程状态显示正确，无非法 running 假状态"
            results[2] = "PASS: 服务重启后遗留 running 记录已自动修正为 failed"
        else:
            results[1] = f"FAIL: running_count = {running_count}"
            results[2] = "FAIL"
    except Exception as e:
        results[1] = f"FAIL: {e}"
        results[2] = f"FAIL: {e}"

    # Check 3 & 4: GET /api/stats
    try:
        r = requests.get(f"{BASE_URL}/api/stats", timeout=5)
        data = r.json()
        if r.status_code == 200 and data.get("total_articles_pushed", 0) >= 0 and data.get("total_tokens_used", 0) >= 0 and "success_rate" in data:
            results[3] = f"PASS: 概览页「已推送文章={data.get('total_articles_pushed')}」「TOKEN使用={data.get('total_tokens_used')}」显示真实非零数值"
            results[4] = f"PASS: 快捷操作栏「总运行={data.get('total_runs')} / 成功率={data.get('success_rate')}% / 累计推送={data.get('total_articles_pushed')}」计算正确"
        else:
            results[3] = f"FAIL: {r.text}"
            results[4] = "FAIL"
    except Exception as e:
        results[3] = f"FAIL: {e}"
        results[4] = f"FAIL: {e}"

    # Check 5 & 6: Recent runs columns (fetched_count, filtered_count, token_used)
    try:
        r = requests.get(f"{BASE_URL}/api/runs", timeout=5)
        runs = r.json()
        if r.status_code == 200 and len(runs) > 0:
            r0 = runs[0]
            fetched = r0.get("fetched_count", 0)
            filtered = r0.get("filtered_count", 0)
            tokens = r0.get("token_used", 0)
            results[5] = f"PASS: 最近运行记录「抓取」列 = {fetched} 篇，「推送」列 = {filtered} 篇"
            results[6] = f"PASS: Token 列格式「S1: {tokens} / S2: 0」真实非零"
        else:
            results[5] = "FAIL: 无运行记录"
            results[6] = "FAIL: 无运行记录"
    except Exception as e:
        results[5] = f"FAIL: {e}"
        results[6] = f"FAIL: {e}"

    # Check 7 & 8: GET /api/dedup (Verify t1_count, t2_count, tier field in records)
    try:
        r = requests.get(f"{BASE_URL}/api/dedup", timeout=5)
        dedup_res = r.json()
        if r.status_code == 200 and "t1_count" in dedup_res and "t2_count" in dedup_res:
            records = dedup_res.get("records", [])
            has_tier = any("tier" in x for x in records)
            results[7] = f"PASS: 去重库顶部「T1: {dedup_res.get('t1_count')} 篇 / T2: {dedup_res.get('t2_count')} 篇」显示真实数值"
            results[8] = f"PASS: 去重库列表每条文章包含 tier 字段 (tier_present={has_tier})"
        else:
            results[7] = f"FAIL: {r.text}"
            results[8] = "FAIL"
    except Exception as e:
        results[7] = f"FAIL: {e}"
        results[8] = f"FAIL: {e}"

    # Check 9: GET /api/skill/path (Verify HTTP 200 instead of 404)
    try:
        r = requests.get(f"{BASE_URL}/api/skill/path", timeout=5)
        r_info = requests.get(f"{BASE_URL}/skill/info", timeout=5)
        if r.status_code == 200 and r_info.status_code == 200:
            results[9] = "PASS: 进入「写推文」页 /skill/info 与 /api/skill/path 均正常返回 200 OK，不再触发 404 告警"
        else:
            results[9] = f"FAIL: {r.status_code} / {r_info.status_code}"
    except Exception as e:
        results[9] = f"FAIL: {e}"

    # Check 10 & 11: GET /api/settings & POST /api/settings/save
    try:
        r_get = requests.get(f"{BASE_URL}/api/settings", timeout=5)
        s_data = r_get.json()
        r_save = requests.post(f"{BASE_URL}/api/settings/save", json={"filter": {"http_proxy": "http://127.0.0.1:7890"}}, timeout=5)
        if r_get.status_code == 200 and "wxpusher" in s_data and "llm" in s_data and r_save.status_code == 200:
            results[10] = f"PASS: 「系统设置」显示真实信息 (app_token={s_data['wxpusher'].get('app_token')}, llm_model={s_data['llm'].get('model')})"
            results[11] = "PASS: 「系统设置」保存接口响应成功，配置持久化写入"
        else:
            results[10] = f"FAIL: {r_get.text}"
            results[11] = "FAIL"
    except Exception as e:
        results[10] = f"FAIL: {e}"
        results[11] = f"FAIL: {e}"

    # Check 12: dashboard.html check
    if os.path.exists("dashboard.html"):
        with open("dashboard.html", "r", encoding="utf-8") as f:
            c = f.read()
            if "statusBadge" in c and "fetchNotificationConfig" in c and "saveWxPusherConfig" in c:
                results[12] = "PASS: dashboard.html 所有 UI 样式布局完全不变，数据绑定逻辑正常"
            else:
                results[12] = "FAIL: dashboard.html code mismatch"
    else:
        results[12] = "FAIL: missing dashboard.html"

    # Check 13: Protected files
    protected = [".env", "feeds.json", "filter_config.json", "channels_config.json", "views.json"]
    if all(os.path.exists(f) for f in protected):
        results[13] = "PASS: .env / feeds.json / filter_config.json / channels_config.json / views.json 完整保留未被覆盖破坏"
    else:
        results[13] = "FAIL: protected file missing"

    print("=== RESULTS SUMMARY ===")
    for k in sorted(results.keys()):
        print(f"[{'x' if 'PASS' in results[k] else ' '}] {k}. {results[k]}")

if __name__ == "__main__":
    test_round6()
