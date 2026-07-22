@echo off
chcp 65001 > nul
:: 修复 #14【跨平台】：计划任务模式（无人值守）: 请在 Windows 任务计划程序的"操作"中设置
:: 环境变量 SCHEDULED_TASK=1，或在命令行以 set SCHEDULED_TASK=1 && run.bat 调用
echo ========================================================
echo   AI 行业硬核资讯全自动处理工作流 (v2.0 缺陷修复增强版)
echo ========================================================
echo.

:: =================== 用户配置指南 ===================
:: 提示: 推荐在同目录下创建 `.env` 文件来配置您的个人 Key 和网络参数
:: 如需配置本地代理，可以在 .env 中填入 HTTP_PROXY=http://127.0.0.1:7890
:: 也可以直接在此处临时设置，例如:
:: set HTTP_PROXY=http://127.0.0.1:7890
:: ===================================================

:: 1. 检测 .env 文件是否存在，首次运行时启动配置向导
if not exist ".env" (
    echo [INFO] 首次运行，未检测到 .env 配置文件，正在启动配置向导...
    echo.
    python setup_wizard.py
    if %errorlevel% neq 0 (
        echo [ERROR] 配置向导异常退出，请手动复制 .env.example 为 .env 并填写配置。
        echo.
        pause
        exit /b 1
    )
    echo.
) else (
    echo [SUCCESS] 检测到本地已存在安全参数配置 .env 文件，准备加载。
)

:: 2. 检查 Python 运行环境
echo [INFO] 正在检测系统中的 Python 运行环境...
where python >nul 2>nul
if %errorlevel% neq 0 (
    echo [ERROR] 系统中未检测到 Python 运行环境，请确保已安装 Python 并将其添加到环境变量 PATH 中。
    echo.
    pause
    exit /b 1
)

:: 3. 创建或检测虚拟环境
if not exist ".venv" (
    echo [INFO] 未检测到 .venv 虚拟环境，正在创建隔离的 Python 虚拟环境...
    python -m venv .venv
    if %errorlevel% neq 0 (
        echo [ERROR] 虚拟环境创建失败，请确保 Python 版本支持 -m venv 并且拥有当前目录的写入权限。
        echo.
        pause
        exit /b 1
    )
    echo [SUCCESS] 虚拟环境创建成功。
) else (
    echo [INFO] 检测到已存在 .venv 虚拟环境，准备启用。
)

:: 4. 激活虚拟环境并安装/同步依赖
echo [INFO] 正在激活虚拟环境并同步最新依赖...
call .venv\Scripts\activate.bat
python -m pip install --upgrade pip -q
pip install -r requirements.txt -q
if %errorlevel% neq 0 (
    echo [ERROR] 依赖同步安装失败，请检查网络连接或 requirements.txt 格式。
    echo.
    pause
    exit /b 1
)
echo [SUCCESS] 依赖项已全部就绪。
echo.

:: 5. 静默执行主 Python 脚本
echo [INFO] 开始静默运行主处理流程，请稍候...
echo --------------------------------------------------------
python ai_news_bot.py
echo --------------------------------------------------------

if %errorlevel% neq 0 (
    echo [WARNING] 机器人工作流执行中出现异常，请检查上方日志。
) else (
    echo [SUCCESS] 机器人工作流运行并推送完毕。
)

echo.
if defined SCHEDULED_TASK (
    echo [INFO] 计划任务模式，自动退出。
) else (
    pause
)
