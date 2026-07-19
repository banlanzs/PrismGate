#!/usr/bin/env bash
# ==============================================================================
# LLM Gateway 压测环境准备 (Shell 版)
# ==============================================================================
# Windows Git Bash 用户注意: 若遇到 "docker.sock" 连接错误,请改用纯 Python 版:
#   python setup.py 1000
#
# 用法:
#   bash setup.sh [用户数]            # 默认 1000
#   bash setup.sh 100                 # 冒烟测试 100 用户
#   bash setup.sh 100 --clean         # 先清后建
# ==============================================================================

set -euo pipefail

N=${1:-1000}
CLEAN=false
[[ "${2:-}" == "--clean" ]] && CLEAN=true

RED="\033[0;31m"
GRN="\033[0;32m"
YLW="\033[0;33m"
NC="\033[0m"

echo "=============================================="
echo " LLM Gateway 压测环境准备 (Shell)"
echo " 目标用户数: $N"
echo "=============================================="

# ---- 0) 检测 docker 可用性 (Windows Docker Desktop 兼容) ----
echo ""
echo "[0/5] 检测 Docker CLI..."

# Windows Docker Desktop 可能需要显式设置 DOCKER_HOST
_docker() {
    if command -v docker.exe &>/dev/null; then
        docker.exe "$@"
    else
        docker "$@"
    fi
}

if ! _docker ps --format '{{.Names}}' &>/dev/null; then
    echo -e "${RED}[ERROR]${NC} docker 无法连接 daemon"
    echo ""
    echo "  Windows Docker Desktop 常见原因:"
    echo "    1. Docker Desktop 未启动"
    echo "    2. Git Bash 子 shell 未继承 DOCKER_HOST 环境变量"
    echo ""
    echo "  解决方案:"
    echo "    a) 在 Docker Desktop 托盘图标右键 → Settings → General →"
    echo "       'Expose daemon on tcp://localhost:2375 without TLS' 勾选"
    echo "       然后: export DOCKER_HOST=tcp://localhost:2375"
    echo "    b) 或直接用纯 Python 版 (推荐):"
    echo "       python setup.py $N"
    exit 1
fi
echo -e "${GRN}[OK]${NC} docker CLI 可用"

MYSQL="_docker exec llm-gateway-mysql mysql -uroot -proot llm_gateway --skip-column-names -N"

# ---- 1) 检查容器 ----
echo ""
echo "[1/5] 检查 Docker 容器状态..."

if ! _docker ps --format '{{.Names}}' | grep -q llm-gateway-mysql; then
    echo -e "${RED}[ERROR]${NC} llm-gateway-mysql 容器未运行"
    echo "  请先执行: docker compose up -d mysql"
    exit 1
fi
echo -e "${GRN}[OK]${NC} MySQL 容器运行中"

if ! _docker ps --format '{{.Names}}' | grep -q llm-gateway; then
    echo -e "${YLW}[WARN]${NC} llm-gateway 容器未运行,压测前记得启动"
fi

# ---- 2) 检查 Python 依赖 ----
echo ""
echo "[2/5] 检查 Python 依赖..."

if ! python -c "import httpx" 2>/dev/null; then
    echo "  安装 httpx..."
    pip install httpx
fi
echo -e "${GRN}[OK]${NC} httpx 可用 ($(python -c 'import httpx; print(httpx.__version__)'))"

# ---- 3) 清理旧测试用户 (可选) ----
echo ""
echo "[3/5] 准备用户数据..."

if $CLEAN; then
    echo "  清理旧测试用户..."
    $MYSQL -e "DELETE FROM app_user WHERE username LIKE 'stress\_%';"
fi

# 查现有测试用户数
EXISTING=$($MYSQL -e "SELECT COUNT(*) FROM app_user WHERE username LIKE 'stress\_%';" || echo "0")
EXISTING=$(echo "$EXISTING" | tr -d '[:space:]')
echo "  现有测试用户: $EXISTING"

# ---- 4) 获取所有 channel 的 gateway_model 列表 ----
echo ""
echo "[4/5] 读取渠道模型映射..."

# 获取所有 (gateway_model, channel_id) 对
MODEL_MAPS=$($MYSQL -e "
    SELECT CONCAT(mm.gateway_model, ':', mm.channel_id, ':', mm.upstream_model)
    FROM model_mapping mm
    JOIN channel c ON c.id = mm.channel_id
    WHERE mm.enabled = 1 AND c.status IN (1, 2)
    ORDER BY mm.channel_id;
" 2>/dev/null || echo "")

if [ -z "$MODEL_MAPS" ]; then
    echo -e "${RED}[ERROR]${NC} 没有可用的 model_mapping (channel 都 disabled/melted?)"
    exit 1
fi

echo "  可用模型映射:"
echo "$MODEL_MAPS" | while read -r line; do
    echo "    $line"
done

# ---- 5) 创建用户 + 权限绑定 ----
echo ""
echo "[5/5] 创建 $N 个测试用户..."

NEED=$((N - EXISTING))
if [ $NEED -le 0 ]; then
    echo -e "${GRN}[OK]${NC} 已有足够的测试用户 ($EXISTING >= $N),跳过创建"
else
    echo "  需创建 $NEED 个新用户..."
    # DynamoDB batch insert style: 每批 100 条
    BATCH=100
    KEY_FILE="test_keys.txt"

    # 先读取已有 keys (如果文件存在)
    if [ -f "$KEY_FILE" ]; then
        cp "$KEY_FILE" "${KEY_FILE}.bak"
    fi
    > "$KEY_FILE"  # 清空

    # 读取全部已有用户到 key 文件 (包括 root 等非 stress 用户)
    $MYSQL -e "SELECT CONCAT(id, ':', api_key) FROM app_user WHERE username LIKE 'stress\_%';" 2>/dev/null >> "$KEY_FILE" || true

    for ((i=0; i<NEED; i+=BATCH)); do
        END=$((i + BATCH))
        [ $END -gt $NEED ] && END=$NEED
        COUNT=$((END - i))
        echo -n "    批次 $((i/BATCH + 1))/$(( (NEED+BATCH-1)/BATCH )) (创建 $COUNT 个) ... "

        # 构建批量 INSERT (含 token 生成)
        SQL=""
        for ((j=i; j<END; j++)); do
            IDX=$((j + EXISTING + 1))  # 避免与已有 ID 冲突 (从已有之后开始)
            USERNAME="stress_user_$IDX"
            # MySQL 8.0+ UUID_SHORT() 生成数字 UUID, 转 hex 后取前 32 字符
            SQL+="INSERT INTO app_user (username, api_key, quota_token, status)
                  VALUES ('$USERNAME',
                          LOWER(CONCAT('sk-stress-', SUBSTRING(MD5(UUID()), 1, 16))),
                          100000, 1);"
        done

        echo "$SQL" | $MYSQL 2>&1 | tail -1 || true

        # 从 DB 读出刚创建的 key 并追加到 key 文件
        START_IDX=$((EXISTING + i + 1))
        END_IDX=$((EXISTING + END))
        $MYSQL -e "
            SELECT CONCAT(id, ':', api_key) FROM app_user
            WHERE username LIKE 'stress\_%'
            ORDER BY id
            LIMIT $COUNT OFFSET $((START_IDX - 1));
        " >> "$KEY_FILE" 2>/dev/null || true

        echo -e "${GRN}done${NC}"
    done

    echo -e "${GRN}[OK]${NC} 测试用户创建完成"
fi

# 统计最终数量
FINAL=$($MYSQL -e "SELECT COUNT(*) FROM app_user WHERE username LIKE 'stress\_%';" 2>/dev/null || echo "0")
FINAL=$(echo "$FINAL" | tr -d '[:space:]')
KEY_COUNT=$(wc -l < test_keys.txt 2>/dev/null || echo "0")

echo ""
echo "=============================================="
echo " 环境准备完成"
echo "=============================================="
echo " 测试用户数:   $FINAL (DB)"
echo " Key 文件:     test_keys.txt ($KEY_COUNT 行)"
echo ""
echo " 下一步:"
echo "   # 冒烟测试"
echo "   python scripts/stress-test/stress_test.py \\"
echo "     --api-keys-file scripts/stress-test/test_keys.txt \\"
echo "     --max-concurrency 100 --duration 60"
echo ""
echo "   # 全量压测"
echo "   python scripts/stress-test/stress_test.py \\"
echo "     --api-keys-file scripts/stress-test/test_keys.txt \\"
echo "     --max-concurrency $N"
echo ""
echo "   # 混合场景"
echo "   python scripts/stress-test/stress_test.py \\"
echo "     --api-keys-file scripts/stress-test/test_keys.txt \\"
echo "     --max-concurrency $N --scenario mixed"
