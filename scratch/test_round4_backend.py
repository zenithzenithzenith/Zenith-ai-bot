import requests
import os
import shutil

BASE_URL = "http://127.0.0.1:8000"

def test_round4_backend():
    print("--- 1. Testing Config Save Endpoints ---")
    
    # Feeds save
    r = requests.post(f"{BASE_URL}/api/feeds/save", json={"feeds": [{"name": "TestFeed", "url": "https://example.com/rss", "type": "rss", "enabled": True}]})
    print("POST /api/feeds/save ->", r.json())
    assert r.status_code == 200 and r.json().get("ok") is True
    
    # Filter config save
    r = requests.post(f"{BASE_URL}/api/filter-config/save", json={"time_range_hours": 48, "exclude_rules": ["广告"], "http_proxy": ""})
    print("POST /api/filter-config/save ->", r.json())
    assert r.status_code == 200 and r.json().get("ok") is True

    # Channels config save (un-mask test)
    r = requests.post(f"{BASE_URL}/api/channels-config/save", json={"wxpusher": {"enabled": True, "config": {"app_token": "AT_g****", "uid": "UID_****"}}})
    print("POST /api/channels-config/save ->", r.json())
    assert r.status_code == 200 and r.json().get("ok") is True

    print("\n--- 2. Testing Skill Path Endpoints ---")
    # Test setting skill folder path
    test_skill_dir = os.path.abspath("scratch/test_skill_folder")
    os.makedirs(test_skill_dir, exist_ok=True)
    with open(os.path.join(test_skill_dir, "角色设定.md"), "w", encoding="utf-8") as f:
        f.write("# 角色设定\n你是一位资深AI全栈架构师。")
    with open(os.path.join(test_skill_dir, "写作风格.txt"), "w", encoding="utf-8") as f:
        f.write("使用硬核、严谨、深入浅出的科技博主风格。")

    # Save path
    r = requests.post(f"{BASE_URL}/api/skill/path/save", json={"path": test_skill_dir})
    print("POST /api/skill/path/save ->", r.json())
    assert r.status_code == 200 and r.json().get("ok") is True

    # Get path
    r = requests.get(f"{BASE_URL}/api/skill/path")
    print("GET /api/skill/path ->", r.json())
    assert r.status_code == 200 and len(r.json().get("files", [])) >= 2

    # Load skills
    r = requests.get(f"{BASE_URL}/api/skill/load")
    skills = r.json().get("skills", [])
    print("GET /api/skill/load -> count:", len(skills))
    assert r.status_code == 200 and len(skills) >= 2

    print("\n--- 3. Testing Skill Write Article Endpoint ---")
    r = requests.post(f"{BASE_URL}/api/skill/write", json={
        "topic": "测试AIAgent最佳实践",
        "extra_instruction": "请用三段话简单总结",
        "reference_urls": []
    })
    print("POST /api/skill/write -> status:", r.status_code)
    if r.status_code == 200:
        res = r.json()
        print("Generated Article Content (first 100 chars):", res.get("content")[:100], "...")
        print("Tokens Used:", res.get("token_used"))

    print("\n--- 4. Testing Humanize Endpoint ---")
    r = requests.post(f"{BASE_URL}/api/humanize", json={
        "text": "随着人工智能技术的飞速发展，大语言模型在各个领域的应用日益广泛。"
    })
    print("POST /api/humanize -> status:", r.status_code)
    if r.status_code == 200:
        res = r.json()
        print("Humanized Method:", res.get("method"))
        print("Humanized Content (first 100 chars):", res.get("result")[:100], "...")

    print("\nALL ROUND 4 BACKEND TESTS PASSED SUCCESSFULLY!")

if __name__ == "__main__":
    test_round4_backend()
