"""AI 新闻机器人 — 桌面入口

启动流程：
1. 后台线程启动 uvicorn（FastAPI 后端）
2. 等待后端就绪
3. 打开 PyWebView 窗口（用户看到的是桌面应用，不是浏览器）
4. 窗口关闭时退出程序

打包后用户体验：双击 exe → 弹出桌面窗口 → 直接使用
"""
import os
import sys
import logging
import threading
import time
import socket
import urllib.request
import urllib.error

# ── PyInstaller --windowed 模式下 sys.stdout/stderr 为 None 或无效，
#    必须在导入任何库之前重定向到文件，否则 uvicorn/logging 写入时崩溃 ──
if getattr(sys, 'frozen', False):
    _log_dir = os.path.join(os.path.dirname(sys.executable), "logs")
    os.makedirs(_log_dir, exist_ok=True)
    _log_file = open(os.path.join(_log_dir, "stdout.log"), "a", encoding="utf-8")
    if not sys.stdout:
        sys.stdout = _log_file
    if not sys.stderr:
        sys.stderr = _log_file

# ── tiktoken 插件注册：PyInstaller 打包后 tiktoken_ext 命名空间包不会被自动发现，
#    必须显式导入，否则 litellm 初始化时报 "Unknown encoding cl100k_base" ──
try:
    import tiktoken_ext.openai_public  # noqa: F401
except Exception:
    pass

# ── 路径处理：PyInstaller 打包后 sys.executable 指向 exe，开发时指向 python.exe ──
if getattr(sys, 'frozen', False):
    APP_DIR = os.path.dirname(sys.executable)
else:
    APP_DIR = os.path.dirname(os.path.abspath(__file__))

# 首次运行：.env 不存在则从 .env.example 自动复制（在 import app 之前执行）
_env_path = os.path.join(APP_DIR, ".env")
if not os.path.exists(_env_path):
    _example = os.path.join(APP_DIR, ".env.example")
    if os.path.exists(_example):
        import shutil
        shutil.copy2(_example, _env_path)
    else:
        open(_env_path, "w", encoding="utf-8").close()

# 确保 logs 目录存在
os.makedirs(os.path.join(APP_DIR, "logs"), exist_ok=True)

BACKEND_HOST = "127.0.0.1"
BACKEND_PORT = 8000


def _setup_file_logging():
    """配置日志写入文件（windowed 模式下无控制台，日志只能写文件）"""
    log_path = os.path.join(APP_DIR, "logs", "uvicorn.log")
    handler = logging.FileHandler(log_path, encoding="utf-8")
    handler.setFormatter(logging.Formatter(
        "%(asctime)s [%(levelname)s] %(name)s: %(message)s"
    ))
    root = logging.getLogger()
    root.setLevel(logging.INFO)
    root.addHandler(handler)


def _port_in_use(port: int) -> bool:
    """检查端口是否被占用"""
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.bind(("127.0.0.1", port))
        sock.close()
        return False
    except OSError:
        return True


def _run_backend():
    """后台线程：启动 uvicorn"""
    _setup_file_logging()
    import uvicorn
    import app as app_module
    uvicorn.run(
        app_module.app,
        host=BACKEND_HOST,
        port=BACKEND_PORT,
        log_level="warning",
        access_log=False,
    )


def _wait_for_backend(timeout=30) -> bool:
    """轮询等待后端 HTTP 就绪（任何 HTTP 响应都算就绪，包括 401）"""
    url = f"http://{BACKEND_HOST}:{BACKEND_PORT}/api/status"
    for _ in range(timeout * 10):
        try:
            urllib.request.urlopen(url, timeout=1)
            return True  # 200 OK
        except urllib.error.HTTPError:
            return True  # 401/403 等 — 服务器已响应
        except (urllib.error.URLError, ConnectionRefusedError, OSError):
            time.sleep(0.1)
        except Exception:
            time.sleep(0.1)
    return False


def _msgbox(text: str, title: str = "AI 新闻机器人"):
    """Windows 原生弹窗（无外部依赖）"""
    try:
        import ctypes
        ctypes.windll.user32.MessageBoxW(0, text, title, 0x10)  # MB_ICONERROR
    except Exception:
        print(text)


# ── 标题栏颜色：用 Windows DWM API 将标题栏/边框设为浅蓝 #3B78E8，
#    与 dashboard 侧边栏渐变终点一致，避免 Windows 默认黑色标题栏 ──
def _apply_titlebar_color(hwnd: int):
    """对指定窗口句柄设置标题栏、边框、文字颜色"""
    try:
        import ctypes
        import ctypes.wintypes

        # DWM 属性常量（Windows 10 2004+ / build 19041+）
        DWMWA_CAPTION_COLOR = 35   # 标题栏背景色
        DWMWA_BORDER_COLOR = 34    # 窗口边框色
        DWMWA_TEXT_COLOR = 36      # 标题文字色

        # COLORREF 格式: 0x00BBGGRR
        # #3B78E8 → R=0x3B G=0x78 B=0xE8 (侧边栏渐变最浅端)
        bg_color = ctypes.wintypes.DWORD(0x00E8783B)
        text_color = ctypes.wintypes.DWORD(0x00FFFFFF)  # 白色文字

        for attr, color in (
            (DWMWA_CAPTION_COLOR, bg_color),
            (DWMWA_BORDER_COLOR, bg_color),
            (DWMWA_TEXT_COLOR, text_color),
        ):
            ctypes.windll.dwmapi.DwmSetWindowAttribute(
                ctypes.wintypes.HWND(hwnd),
                ctypes.wintypes.DWORD(attr),
                ctypes.byref(color),
                ctypes.wintypes.DWORD(ctypes.sizeof(color)),
            )
    except Exception:
        pass


def _titlebar_color_thread(window_title: str):
    """后台线程：轮询等待窗口出现后立即应用标题栏颜色"""
    import ctypes
    for _ in range(50):  # 最多等 5 秒
        time.sleep(0.1)
        hwnd = ctypes.windll.user32.FindWindowW(None, window_title)
        if hwnd:
            _apply_titlebar_color(hwnd)
            return


def main():
    # 1. 检查端口是否被占用（可能已有实例在运行）
    if _port_in_use(BACKEND_PORT):
        _msgbox(
            f"端口 {BACKEND_PORT} 已被占用。\n"
            "可能已有一个实例在运行，请先关闭它再重试。",
            "启动失败"
        )
        sys.exit(1)

    # 2. 启动后端线程
    backend_thread = threading.Thread(target=_run_backend, daemon=True)
    backend_thread.start()

    # 3. 等待后端就绪
    if not _wait_for_backend():
        _msgbox(
            "后端启动失败，请检查 logs/uvicorn.log 日志文件。",
            "启动失败"
        )
        sys.exit(1)

    # 4. 打开 PyWebView 窗口
    try:
        import webview
        _window_title = "AI 新闻机器人"
        webview.create_window(
            _window_title,
            f"http://{BACKEND_HOST}:{BACKEND_PORT}",
            width=1400,
            height=900,
            min_size=(1000, 600),
        )
        # 在 webview.start() 之前启动标题栏着色线程
        threading.Thread(
            target=_titlebar_color_thread,
            args=(_window_title,),
            daemon=True,
        ).start()
        webview.start()
    except ImportError:
        # pywebview 未安装，回退到浏览器
        import webbrowser
        webbrowser.open(f"http://{BACKEND_HOST}:{BACKEND_PORT}")
        _msgbox(
            "PyWebView 未安装，已在浏览器中打开。\n"
            "关闭浏览器窗口不会自动关闭程序。",
            "提示"
        )
        # 保持进程运行
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            pass
    except Exception as e:
        _msgbox(f"窗口启动失败: {e}", "启动失败")

    # 5. 窗口关闭后强制退出（daemon 线程会自动回收，但 uvicorn 可能卡住）
    os._exit(0)


if __name__ == "__main__":
    main()
