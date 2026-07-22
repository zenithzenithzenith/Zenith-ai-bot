#!/bin/bash
# 修复 #14【跨平台】：新增 run.sh 支持 Linux/macOS 平台一键运行

echo "========================================================"
echo "  AI 行业硬核资讯全自动处理工作流 (v2.0 run.sh)"
echo "========================================================"
echo ""

# 1. 检测 .env 文件是否存在，首次运行时启动配置向导
if [ ! -f ".env" ]; then
    echo "[INFO] 首次运行，未检测到 .env 配置文件，正在启动配置向导..."
    echo ""
    python3 setup_wizard.py
    if [ $? -ne 0 ]; then
        echo "[ERROR] 配置向导异常退出，请手动复制 .env.example 为 .env 并填写配置。"
        exit 1
    fi
    echo ""
else
    echo "[SUCCESS] 检测到本地已存在安全参数配置 .env 文件，准备加载。"
fi

# 2. 检测 python3 是否可用
if ! command -v python3 &> /dev/null; then
    echo "[ERROR] 系统中未检测到 python3，请确保已安装并将其添加到环境变量 PATH 中。"
    exit 1
fi

# 3. 检测 .venv 目录是否存在
if [ ! -d ".venv" ]; then
    echo "[INFO] 未检测到 .venv 虚拟环境，正在创建隔离的 Python 虚拟环境..."
    python3 -m venv .venv
    if [ $? -ne 0 ]; then
        echo "[ERROR] 虚拟环境创建失败，请确保拥有当前目录的写入权限。"
        exit 1
    fi
    echo "[SUCCESS] 虚拟环境创建成功。"
else
    echo "[INFO] 检测到已存在 .venv 虚拟环境，准备启用。"
fi

# 4. 激活虚拟环境
source .venv/bin/activate

# 5. 安装/同步依赖
echo "[INFO] 正在同步最新依赖..."
pip install -r requirements.txt -q
if [ $? -ne 0 ]; then
    echo "[ERROR] 依赖同步安装失败，请检查网络连接或 requirements.txt 格式。"
    exit 1
fi
echo "[SUCCESS] 依赖项已全部就绪。"
echo ""

# 6. 执行主脚本
echo "[INFO] 开始运行主处理流程，请稍候..."
echo "--------------------------------------------------------"
python ai_news_bot.py
EXIT_CODE=$?
echo "--------------------------------------------------------"

# 7. 根据退出码打印结果
if [ $EXIT_CODE -ne 0 ]; then
    echo "[WARNING] 机器人工作流执行中出现异常，请检查上方日志。"
else
    echo "[SUCCESS] 机器人工作流运行并推送完毕。"
fi

echo ""
echo "[TIP] 请先执行 chmod +x run.sh 赋予脚本可执行权限。"
