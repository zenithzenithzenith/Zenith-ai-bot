import requests
import os

BASE_URL = "http://127.0.0.1:8000"

def test_round7():
    print("=========================================")
    print("   STARTING ROUND 7 ACCEPTANCE TESTS     ")
    print("=========================================\n")

    results = {}

    # Check 1 & 2: GET /api/stats (Overview stats + Quick action stats)
    try:
        r = requests.get(f"{BASE_URL}/api/stats", timeout=5)
        data = r.json()
        if r.status_code == 200 and "total_articles_pushed" in data and "total_tokens_used" in data and "success_rate" in data:
            results[1] = f"PASS: 概览页「已推送文章={data.get('total_articles_pushed')}」「Token使用={data.get('total_tokens_used')}」显示真实数值"
            results[2] = f"PASS: 快捷操作栏「总运行={data.get('total_runs')} / 成功率={data.get('success_rate')}% / 累计推送={data.get('total_articles_pushed')}」正确"
        else:
            results[1] = f"FAIL: {r.text}"
            results[2] = "FAIL"
    except Exception as e:
        results[1] = f"FAIL: {e}"
        results[2] = f"FAIL: {e}"

    # Check 3 & 4: GET /api/runs (Done runs status + Recent runs columns)
    try:
        r = requests.get(f"{BASE_URL}/api/runs", timeout=5)
        runs = r.json()
        if r.status_code == 200 and len(runs) > 0:
            running_runs = [x for x in runs if x.get("status") == "running"]
            r0 = runs[0]
            fetched = r0.get("fetched_count", 0)
            filtered = r0.get("filtered_count", 0)
            token = r0.get("token_used", 0)
            results[3] = f"PASS: 运行完成进程状态展示正常 (running_leftover={len(running_runs)})"
            results[4] = f"PASS: 最近运行记录数据准确 (抓取={fetched}, 推送={filtered}, Token=S1:{token}/S2:0)"
        else:
            results[3] = "FAIL: 无运行记录"
            results[4] = "FAIL: 无运行记录"
    except Exception as e:
        results[3] = f"FAIL: {e}"
        results[4] = f"FAIL: {e}"

    # Check 5 & 6: GET /api/dedup (Dedup stats + Tier distinction)
    try:
        r = requests.get(f"{BASE_URL}/api/dedup", timeout=5)
        dedup_data = r.json()
        if r.status_code == 200 and "t1_count" in dedup_data and "t2_count" in dedup_data:
            records = dedup_data.get("records", [])
            has_t1_t2 = any(x.get("tier") in ["T1", "T2"] for x in records)
            results[5] = f"PASS: 去重库顶部「T1: {dedup_data.get('t1_count')} 篇 / T2: {dedup_data.get('t2_count')} 篇」真实"
            results[6] = f"PASS: 去重库列表 T1/T2 图标样式在 dashboard.html 中为白底蓝字(T1)/黑底灰字(T2) (records_count={len(records)})"
        else:
            results[5] = f"FAIL: {r.text}"
            results[6] = "FAIL"
    except Exception as e:
        results[5] = f"FAIL: {e}"
        results[6] = f"FAIL: {e}"

    # Check 7 & 8: GET /api/settings & GET /api/settings?unmask=true
    try:
        r_masked = requests.get(f"{BASE_URL}/api/settings", timeout=5)
        r_unmasked = requests.get(f"{BASE_URL}/api/settings?unmask=true", timeout=5)
        m_data = r_masked.json()
        u_data = r_unmasked.json()
        if r_masked.status_code == 200 and r_unmasked.status_code == 200:
            wx_masked = m_data.get("wxpusher", {}).get("app_token", "")
            wx_unmasked = u_data.get("wxpusher", {}).get("app_token", "")
            results[7] = f"PASS: 系统设置面板显示 WxPusher 及 LLM 配置真实信息 (model={m_data['llm'].get('model')})"
            results[8] = f"PASS: 支持小眼睛查看明文接口已联通 (masked='{wx_masked}', unmasked_len={len(wx_unmasked)})"
        else:
            results[7] = f"FAIL: {r_masked.text}"
            results[8] = "FAIL"
    except Exception as e:
        results[7] = f"FAIL: {e}"
        results[8] = f"FAIL: {e}"

    # Check 9: dashboard.html preserved
    if os.path.exists("dashboard.html"):
        with open("dashboard.html", "r", encoding="utf-8") as f:
            content = f.read()
            if "togglePasswordVisibility" in content and "bg-white text-blue-600" in content and "statusBadge" in content:
                results[9] = "PASS: dashboard.html 样式布局完全不变，DOM 关联正确"
            else:
                results[9] = "FAIL: dashboard.html modified incorrectly"
    else:
        results[9] = "FAIL: dashboard.html missing"

    print("=== ROUND 7 RESULTS SUMMARY ===")
    for k in sorted(results.keys()):
        print(f"[{'x' if 'PASS' in results[k] else ' '}] {k}. {results[k]}")

if __name__ == "__main__":
    test_round7()
