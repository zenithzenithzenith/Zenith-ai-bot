import requests
import time
import subprocess
import sys

def test_endpoints():
    base_url = "http://localhost:8000"
    
    print("Testing GET / ...")
    r = requests.get(f"{base_url}/")
    print(f"GET / -> Status: {r.status_code}, HTML length: {len(r.text)}")
    assert r.status_code == 200
    
    print("Testing GET /api/status ...")
    r = requests.get(f"{base_url}/api/status")
    print(f"GET /api/status -> {r.json()}")
    assert r.status_code == 200
    
    print("Testing GET /api/stats ...")
    r = requests.get(f"{base_url}/api/stats")
    print(f"GET /api/stats -> {r.json()}")
    assert r.status_code == 200
    
    print("Testing GET /api/runs ...")
    r = requests.get(f"{base_url}/api/runs")
    runs = r.json()
    print(f"GET /api/runs -> count: {len(runs)}")
    assert r.status_code == 200
    
    if len(runs) > 0:
        latest_run_id = runs[0]["id"]
        print(f"Testing GET /api/runs/{latest_run_id}/articles ...")
        r = requests.get(f"{base_url}/api/runs/{latest_run_id}/articles")
        articles = r.json()
        print(f"GET /api/runs/{latest_run_id}/articles -> count: {len(articles)}")
        assert r.status_code == 200
        if len(articles) > 0:
            print(f"Sample article: title='{articles[0].get('title')}', tier='{articles[0].get('tier')}', summary='{articles[0].get('summary')}'")
    
    print("Testing GET /api/dedup ...")
    r = requests.get(f"{base_url}/api/dedup")
    dedup_list = r.json()
    print(f"GET /api/dedup -> count: {len(dedup_list)}")
    assert r.status_code == 200
    
    print("Testing GET /api/feeds ...")
    r = requests.get(f"{base_url}/api/feeds")
    feeds = r.json()
    print(f"GET /api/feeds -> count: {len(feeds)}")
    assert r.status_code == 200
    
    print("Testing GET /api/filter-config ...")
    r = requests.get(f"{base_url}/api/filter-config")
    filter_cfg = r.json()
    print(f"GET /api/filter-config -> time_range_hours: {filter_cfg.get('time_range_hours')}")
    assert r.status_code == 200
    
    print("Testing GET /api/channels-config ...")
    r = requests.get(f"{base_url}/api/channels-config")
    channels_cfg = r.json()
    print(f"GET /api/channels-config -> desensitized keys: {channels_cfg.get('wxpusher', {}).get('config', {})}")
    assert r.status_code == 200

    print("\nALL API ENDPOINTS TESTED SUCCESSFULLY!")

if __name__ == "__main__":
    test_endpoints()
