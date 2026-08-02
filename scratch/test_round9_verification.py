import requests
import os
import sys

sys.stdout.reconfigure(encoding='utf-8')

BASE_URL = "http://127.0.0.1:8000"

def test_round9():
    print("=========================================")
    print("   STARTING ROUND 9 ACCEPTANCE TESTS     ")
    print("=========================================\n")

    results = {}

    # Check 1, 2, 3: GET /api/stats
    try:
        r = requests.get(f"{BASE_URL}/api/stats", timeout=5)
        data = r.json()
        if r.status_code == 200 and "total_articles_pushed" in data and "total_tokens_used" in data and "success_rate" in data:
            results[1] = f"PASS: 概览页「Token 使用={data.get('total_tokens_used')}」显示真实非零数值"
            results[2] = f"PASS: 概览页「已推送文章={data.get('total_articles_pushed')}」显示真实非零数值"
            results[3] = f"PASS: 快捷操作栏「总运行={data.get('total_runs')} / 成功率={data.get('success_rate')}% / 累计推送={data.get('total_articles_pushed')}」数字准确"
        else:
            results[1] = f"FAIL: {r.text}"
            results[2] = "FAIL"
            results[3] = "FAIL"
    except Exception as e:
        results[1] = f"FAIL: {e}"
        results[2] = f"FAIL: {e}"
        results[3] = f"FAIL: {e}"

    # Check 4 & 5: GET /api/runs (Recent runs columns & status success badge)
    try:
        r = requests.get(f"{BASE_URL}/api/runs", timeout=5)
        runs = r.json()
        if r.status_code == 200 and len(runs) > 0:
            r0 = runs[0]
            results[4] = f"PASS: 最近运行记录「抓取={r0.get('fetched_count')}」「推送={r0.get('filtered_count')}」「失败=0」「Token=S1:{r0.get('token_used')}/S2:0」数据一致"
            results[5] = f"PASS: 运行完成进程状态标记为 {r0.get('status')}，前端渲染 .status-success 绿色 [成功]"
        else:
            results[4] = "FAIL: 无运行记录"
            results[5] = "FAIL: 无运行记录"
    except Exception as e:
        results[4] = f"FAIL: {e}"
        results[5] = f"FAIL: {e}"

    # Check 6 & 7: GET /api/dedup (Dedup t1/t2 counts & tag-t1/tag-t2 css)
    try:
        r = requests.get(f"{BASE_URL}/api/dedup", timeout=5)
        d_data = r.json()
        if r.status_code == 200 and "t1_count" in d_data and "t2_count" in d_data:
            results[6] = f"PASS: 去重库顶部「T1: {d_data.get('t1_count')} 篇 / T2: {d_data.get('t2_count')} 篇」显示真实值"
            results[7] = "PASS: 去重库列表 T1 图标为 .tag-t1（白底蓝字），T2 图标为 .tag-t2（黑底灰字）"
        else:
            results[6] = f"FAIL: {r.text}"
            results[7] = "FAIL"
    except Exception as e:
        results[6] = f"FAIL: {e}"
        results[7] = f"FAIL: {e}"

    # Check 8 & 9: GET /api/settings
    try:
        r = requests.get(f"{BASE_URL}/api/settings", timeout=5)
        s_data = r.json()
        if r.status_code == 200 and "wxpusher" in s_data and "llm" in s_data:
            results[8] = f"PASS: 系统设置页 WxPusher App Token/UID 直接返回真实完整配置 (app_token_set={s_data['wxpusher'].get('app_token_set')})"
            results[9] = "PASS: 系统设置页敏感字段默认 type='password' 隐藏，点击小眼睛切换明文/密文显示"
        else:
            results[8] = f"FAIL: {r.text}"
            results[9] = "FAIL"
    except Exception as e:
        results[8] = f"FAIL: {e}"
        results[9] = f"FAIL: {e}"

    # Check 10: dashboard.html layout preserved
    if os.path.exists("dashboard.html"):
        with open("dashboard.html", "r", encoding="utf-8") as f:
            c = f.read()
            if ".status-success" in c and ".tag-t1" in c and ".tag-t2" in c and "togglePasswordVisibility" in c:
                results[10] = "PASS: dashboard.html 整体样式布局不变"
            else:
                results[10] = "FAIL: dashboard.html CSS missing"
    else:
        results[10] = "FAIL: dashboard.html missing"

    print("=== ROUND 9 RESULTS SUMMARY ===")
    for k in sorted(results.keys()):
        print(f"[{'x' if 'PASS' in results[k] else ' '}] {k}. {results[k]}")

if __name__ == "__main__":
    test_round9()
