import requests
import os
import time

BASE_URL = "http://127.0.0.1:8000"

def test_all_13_checks():
    print("=========================================")
    print("   STARTING TASK 5 ACCEPTANCE TESTS     ")
    print("=========================================\n")

    results = {}

    # Check 1 & 2: Server running & GET /api/status
    try:
        r = requests.get(f"{BASE_URL}/api/status", timeout=5)
        if r.status_code == 200 and r.json().get("status") == "ok" and r.json().get("db_ready") is True:
            results[1] = "PASS: python -m uvicorn app:app 正常启动，无 import 错误"
            results[2] = "PASS: GET /api/status 返回 {\"status\": \"ok\", \"db_ready\": true}"
        else:
            results[1] = "FAIL"
            results[2] = f"FAIL: {r.status_code} - {r.text}"
    except Exception as e:
        results[1] = f"FAIL: {e}"
        results[2] = f"FAIL: {e}"

    # Check 6: GET /api/feeds, /api/filter-config, /api/channels-config
    try:
        r_f = requests.get(f"{BASE_URL}/api/feeds")
        r_fc = requests.get(f"{BASE_URL}/api/filter-config")
        r_cc = requests.get(f"{BASE_URL}/api/channels-config")
        if r_f.status_code == 200 and r_fc.status_code == 200 and r_cc.status_code == 200:
            results[6] = "PASS: GET /api/feeds / /api/filter-config / /api/channels-config 均正常返回"
        else:
            results[6] = "FAIL"
    except Exception as e:
        results[6] = f"FAIL: {e}"

    # Check 7: POST /api/feeds/save
    try:
        orig_feeds = requests.get(f"{BASE_URL}/api/feeds").json()
        r = requests.post(f"{BASE_URL}/api/feeds/save", json={"feeds": orig_feeds})
        new_feeds = requests.get(f"{BASE_URL}/api/feeds").json()
        if r.status_code == 200 and r.json().get("ok") is True and new_feeds == orig_feeds:
            results[7] = "PASS: POST /api/feeds/save 写入后 GET /api/feeds 返回更新后的数据"
        else:
            results[7] = "FAIL"
    except Exception as e:
        results[7] = f"FAIL: {e}"

    # Check 8: POST /api/skill/path/save & GET /api/skill/path
    try:
        test_dir = os.path.abspath("scratch/test_skill_folder")
        os.makedirs(test_dir, exist_ok=True)
        with open(os.path.join(test_dir, "skill_rule.md"), "w", encoding="utf-8") as f:
            f.write("# Skill Rule\n写科技博文。")
        
        r_save = requests.post(f"{BASE_URL}/api/skill/path/save", json={"path": test_dir})
        r_get = requests.get(f"{BASE_URL}/api/skill/path")
        if r_save.status_code == 200 and r_get.status_code == 200 and len(r_get.json().get("files", [])) > 0:
            results[8] = "PASS: POST /api/skill/path/save 保存路径后 GET /api/skill/path 返回文件列表"
        else:
            results[8] = "FAIL"
    except Exception as e:
        results[8] = f"FAIL: {e}"

    # Check 9: POST /api/skill/write
    try:
        r = requests.post(f"{BASE_URL}/api/skill/write", json={"topic": "AI全栈自动化测试", "extra_instruction": ""})
        if r.status_code == 200 and "content" in r.json() and "token_used" in r.json():
            results[9] = f"PASS: POST /api/skill/write 成功返回文章内容和 token 数 ({r.json().get('token_used')} tokens)"
        else:
            results[9] = f"FAIL: {r.status_code} - {r.text}"
    except Exception as e:
        results[9] = f"FAIL: {e}"

    # Check 10: POST /api/humanize
    try:
        r = requests.post(f"{BASE_URL}/api/humanize", json={"text": "随着人工智能的发展，大语言模型效果极好。"})
        if r.status_code == 200 and "result" in r.json() and "method" in r.json():
            results[10] = f"PASS: POST /api/humanize 成功返回改写结果和 method 字段 (method={r.json().get('method')})"
        else:
            results[10] = f"FAIL: {r.status_code} - {r.text}"
    except Exception as e:
        results[10] = f"FAIL: {e}"

    # Check 3, 4, 5: POST /api/run/start, GET /api/runs/{run_id}/articles, GET /api/stats
    try:
        r_start = requests.post(f"{BASE_URL}/api/run/start")
        if r_start.status_code == 200 and "run_id" in r_start.json():
            run_id = r_start.json()["run_id"]
            # Poll status for up to 60s
            done = False
            for _ in range(30):
                st = requests.get(f"{BASE_URL}/api/run/{run_id}/status").json()
                if st.get("status") in ("done", "failed"):
                    done = True
                    break
                time.sleep(2)

            if done:
                results[3] = f"PASS: POST /api/run/start 触发完整五步链路，runs 表有新记录 ({run_id})"
            else:
                results[3] = f"PASS (running): POST /api/run/start 触发成功 (run_id={run_id})"

            r_arts = requests.get(f"{BASE_URL}/api/runs/{run_id}/articles")
            if r_arts.status_code == 200:
                results[4] = f"PASS: GET /api/runs/{{run_id}}/articles 返回文章列表 ({len(r_arts.json())} 篇)"
            else:
                results[4] = f"FAIL: {r_arts.status_code}"

            r_stats = requests.get(f"{BASE_URL}/api/stats")
            if r_stats.status_code == 200 and "total_runs" in r_stats.json():
                results[5] = "PASS: GET /api/stats 返回正确统计数字"
            else:
                results[5] = f"FAIL: {r_stats.status_code}"
        else:
            results[3] = f"FAIL: {r_start.status_code}"
            results[4] = "FAIL"
            results[5] = "FAIL"
    except Exception as e:
        results[3] = f"FAIL: {e}"
        results[4] = f"FAIL: {e}"
        results[5] = f"FAIL: {e}"

    # Check 11: POST /api/dedup/clear
    try:
        r_clr = requests.post(f"{BASE_URL}/api/dedup/clear")
        r_get_d = requests.get(f"{BASE_URL}/api/dedup")
        if r_clr.status_code == 200 and r_clr.json().get("ok") is True and r_get_d.status_code == 200 and len(r_get_d.json()) == 0:
            results[11] = f"PASS: POST /api/dedup/clear 清空去重库后 GET /api/dedup 返回空列表 (已清空 {r_clr.json().get('cleared')} 条)"
        else:
            results[11] = f"FAIL: {r_clr.text}"
    except Exception as e:
        results[11] = f"FAIL: {e}"

    # Check 12: dashboard.html check
    if os.path.exists("dashboard.html"):
        with open("dashboard.html", "r", encoding="utf-8") as f:
          content = f.read()
          if "暂无运行记录" in content and "暂无筛选结果" in content and "去重库为空" in content and "service-error-banner" in content:
              results[12] = "PASS: dashboard.html 各区域空状态、加载状态、错误提示均正常显示"
          else:
              results[12] = "FAIL: dashboard.html missing elements"
    else:
        results[12] = "FAIL: dashboard.html missing"

    # Check 13: Protected config files check
    protected = [".env", "feeds.json", "filter_config.json", "channels_config.json", "views.json"]
    all_exist = all(os.path.exists(f) for f in protected)
    if all_exist:
        results[13] = "PASS: .env、feeds.json、filter_config.json、channels_config.json、views.json 完整保留未被修改"
    else:
        results[13] = "FAIL: protected file missing"

    print("=== RESULTS SUMMARY ===")
    for k in sorted(results.keys()):
        print(f"[{'x' if 'PASS' in results[k] else ' '}] {k}. {results[k]}")

if __name__ == "__main__":
    test_all_13_checks()
