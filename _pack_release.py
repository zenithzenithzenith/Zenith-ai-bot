"""发布包打包脚本 - 由 make_release.bat 调用"""
import zipfile
import os
import sys

def main():
    os.chdir(os.path.dirname(os.path.abspath(__file__)))
    output = "ai_news_bot_release.zip"

    if os.path.exists(output):
        os.remove(output)

    include_ext = {".py", ".html", ".bat", ".json", ".txt", ".js", ".example", ".md", ".png", ".jpg", ".jpeg", ".webp"}
    exclude_dirs = {".venv", ".venv312", "build", "dist", "__pycache__", ".git", ".temp", "logs", "scratch", ".zcode", "skills"}
    exclude_files = {".env", "ai_news_bot.db", "bot_data.db", "activation_code.txt", "views.json", ".gitignore", "ai_news_bot_release.zip", "make_release.bat", "_pack_release.py", "scheduler_config.json", "feed_groups.json"}

    z = zipfile.ZipFile(output, "w", zipfile.ZIP_DEFLATED)
    count = 0
    for dirpath, dirnames, filenames in os.walk("."):
        dirnames[:] = [d for d in dirnames if d not in exclude_dirs and not d.startswith(".")]
        for f in filenames:
            if f in exclude_files:
                continue
            ext = os.path.splitext(f)[1]
            full = os.path.join(dirpath, f)
            if ext in include_ext or full == os.path.join(".", ".env.example"):
                z.write(full)
                count += 1
                print(f"  + {full}")
    z.close()

    sz = os.path.getsize(output)
    print(f"\nDone: {count} files -> {output} ({sz / 1024:.0f} KB)")
    return 0

if __name__ == "__main__":
    sys.exit(main())
