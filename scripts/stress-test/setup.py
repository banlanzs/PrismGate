#!/usr/bin/env python3
"""
LLM Gateway 压测环境准备 (纯 Python 版)
=========================================
功能:
  1. 创建 N 个测试用户 (每人独立 API Key),规避用户级限流 (60/min/key)
  2. 输出 test_keys.txt 供 stress_test.py 使用

优势 (vs setup.sh):
  - 纯 Python,跨平台 (Windows/Linux/macOS),不依赖 docker CLI
  - 直接连 MySQL (pymysql),不依赖 docker exec
  - 批量 INSERT + 自动 key 生成

用法:
  python setup.py 1000                # 创建 1000 个测试用户
  python setup.py 100                 # 冒烟测试用
  python setup.py 100 --clean         # 先清后建

前置:
  - Docker 容器运行中 (MySQL 端口 3307 开放)
  - pip install pymysql (自动 try-install)
"""

import sys
import os
import json
import uuid
import hashlib

# ---------------------------------------------------------------------------
# 0) Ensure dependencies
# ---------------------------------------------------------------------------
try:
    import pymysql
except ImportError:
    print("[INFO] pymysql 未安装，自动安装中 ...")
    import subprocess
    # 优先用 uv (用户可能在用), 其次 pip
    for installer in (["uv", "pip", "install", "pymysql"],
                       [sys.executable, "-m", "pip", "install", "pymysql"]):
        try:
            subprocess.check_call(installer)
            import pymysql
            break
        except Exception:
            continue
    else:
        print("[ERROR] 无法安装 pymysql，请手动安装:")
        print("  uv pip install pymysql")
        print("  或 pip install --system pymysql")
        sys.exit(1)

# ---------------------------------------------------------------------------
# 1) Config
# ---------------------------------------------------------------------------
DB_HOST = "127.0.0.1"
DB_PORT = 3307       # 宿主端口 (compose 映射)
DB_USER = "root"
DB_PASS = "root"
DB_NAME = "llm_gateway"

N = int(sys.argv[1]) if len(sys.argv) > 1 else 1000
CLEAN = "--clean" in sys.argv
KEY_FILE = "test_keys.txt"
BATCH = 100           # 每批 INSERT 行数


def get_conn():
    return pymysql.connect(
        host=DB_HOST, port=DB_PORT, user=DB_USER,
        password=DB_PASS, database=DB_NAME,
        charset="utf8mb4", autocommit=True,
    )


def main():
    print("=" * 60)
    print(f" LLM Gateway 压测环境准备 (Python)")
    print(f" 目标用户数: {N}")
    print(f" DB: {DB_HOST}:{DB_PORT}")
    print("=" * 60)

    # ---- 检查连通性 ----
    print("\n[1/4] 检查 MySQL 连通性...")
    try:
        conn = get_conn()
        print(f"  [OK] 已连接 MySQL ({DB_HOST}:{DB_PORT})")
    except Exception as e:
        print(f"  [ERROR] 无法连接 MySQL: {e}")
        print(f"  请确认 Docker 容器运行中: docker compose up -d")
        return 1

    try:
        cur = conn.cursor()

        # ---- 2) 清理 + 检查现有用户 ----
        print(f"\n[2/4] 准备用户数据...")
        if CLEAN:
            cur.execute("DELETE FROM app_user WHERE username LIKE 'stress\\\\_%'")
            print(f"  已清理旧测试用户")

        cur.execute("SELECT COUNT(*) FROM app_user WHERE username LIKE 'stress\\\\_%'")
        existing = cur.fetchone()[0]
        print(f"  现有测试用户: {existing}")

        need = N - existing
        if need <= 0:
            print(f"  [OK] 已有足够的测试用户 ({existing} >= {N}),跳过创建")
        else:
            # ---- 3) 创建用户 ----
            print(f"\n[3/4] 创建 {need} 个测试用户...")
            # 重新打开文件 (覆盖)
            with open(KEY_FILE, "w", encoding="utf-8") as kf:
                pass

            # 先写已有 key
            cur.execute(
                "SELECT CONCAT(id, ':', api_key) FROM app_user "
                "WHERE username LIKE 'stress\\\\_%' ORDER BY id"
            )
            with open(KEY_FILE, "a", encoding="utf-8") as kf:
                for row in cur.fetchall():
                    kf.write(row[0] + "\n")

            # 批量创建
            total_batches = (need + BATCH - 1) // BATCH
            created_so_far = 0

            for batch_idx in range(total_batches):
                batch_start = batch_idx * BATCH
                batch_end = min(batch_start + BATCH, need)
                count = batch_end - batch_start

                progress_msg = (
                    f"    批次 {batch_idx+1}/{total_batches} "
                    f"(创建 {count} 个) ... "
                )
                print(progress_msg, end="", flush=True)

                # 构建批量 SQL
                values_parts = []
                for i in range(batch_start, batch_end):
                    idx = existing + i + 1
                    username = f"stress_user_{idx}"
                    # 生成唯一 key: sk-stress- + MD5(UUID) 前 16 字符
                    raw = str(uuid.uuid4()) + str(idx)
                    suffix = hashlib.md5(raw.encode()).hexdigest()[:16]
                    api_key = f"sk-stress-{suffix}"
                    values_parts.append(
                        f"('{username}', '{api_key}', 100000, 1)"
                    )

                sql = (
                    "INSERT INTO app_user (username, api_key, quota_token, status) "
                    "VALUES " + ", ".join(values_parts)
                )
                cur.execute(sql)
                created_so_far += count

                # 读出刚创建的 key 追加到文件
                start_idx = existing + batch_start + 1
                end_idx = existing + batch_end
                cur.execute(
                    "SELECT CONCAT(id, ':', api_key) FROM app_user "
                    "WHERE username LIKE 'stress\\\\_%' "
                    "ORDER BY id "
                    f"LIMIT {count} OFFSET {start_idx - 1}"
                )
                with open(KEY_FILE, "a", encoding="utf-8") as kf:
                    for row in cur.fetchall():
                        kf.write(row[0] + "\n")

                print("done")

            print(f"  [OK] 共创建 {created_so_far} 个用户")

        # ---- 4) 验证 + 生成模型池 ----
        print(f"\n[4/4] 验证 + 生成模型池...")
        cur.execute("SELECT COUNT(*) FROM app_user WHERE username LIKE 'stress\\\\_%'")
        final = cur.fetchone()[0]

        key_lines = 0
        if os.path.exists(KEY_FILE):
            with open(KEY_FILE, encoding="utf-8") as f:
                key_lines = sum(1 for _ in f)

        print(f"  DB 用户数: {final}")
        print(f"  Key 文件:  {KEY_FILE} ({key_lines} 行)")

        # 生成模型池 JSON (按协议分组)
        cur.execute("""
            SELECT DISTINCT mm.gateway_model, c.protocol
            FROM model_mapping mm
            JOIN channel c ON c.id = mm.channel_id
            WHERE mm.enabled = 1 AND c.status IN (1, 2)
            ORDER BY c.protocol, mm.gateway_model
        """)
        by_proto: dict[str, list[str]] = {}
        for model, proto in cur.fetchall():
            by_proto.setdefault(proto, []).append(model)

        model_pool_path = "model_pool.json"
        with open(model_pool_path, "w", encoding="utf-8") as f:
            json.dump(by_proto, f, indent=2, ensure_ascii=False)

        print(f"  模型池文件: {model_pool_path}")
        total_all = 0
        for proto, models in sorted(by_proto.items()):
            print(f"    {proto}: {len(models)} models")
            total_all += len(models)

    # ---- 可选: 验证模型可用性 ----
    if "--validate" in sys.argv:
        print(f"\n[可选] 验证模型可用性 (发送测试请求)...")
        import subprocess as sp
        validated = {}
        key_file = KEY_FILE
        key = None
        if os.path.exists(key_file):
            with open(key_file, encoding="utf-8") as f:
                first = f.readline().strip()
                if ":" in first:
                    key = first.split(":", 1)[1]
        if not key:
            print("  跳过: 无可用 API Key")
        else:
            base_url = "http://localhost:8899"
            for proto, models in sorted(by_proto.items()):
                valid = []
                for model in models:
                    path = "/v1/chat/completions" if proto != "ANTHROPIC" else "/v1/messages"
                    try:
                        r = sp.run([
                            "curl", "-s", "-o", os.devnull, "-w", "%{http_code}",
                            f"{base_url}{path}",
                            "-H", f"Authorization: Bearer {key}",
                            "-H", "Content-Type: application/json",
                            "-d", f'{{"model":"{model}","messages":[{{"role":"user","content":"hi"}}],"max_tokens":3}}'
                        ], capture_output=True, text=True, timeout=15)
                        code = r.stdout.strip()
                        ok = code == "200"
                        print(f"    {proto}/{model}: {'OK' if ok else code}")
                        if ok:
                            valid.append(model)
                    except Exception:
                        print(f"    {proto}/{model}: TIMEOUT")
                if valid:
                    validated[proto] = valid
            if validated:
                with open(model_pool_path, "w", encoding="utf-8") as f:
                    json.dump(validated, f, indent=2, ensure_ascii=False)
                print(f"\n  [OK] 已验证模型池: {sum(len(v) for v in validated.values())} 个有效模型")

    finally:
        conn.close()

    # ---- 完成 ----
    print()
    print("=" * 60)
    print(" 环境准备完成")
    print("=" * 60)
    print()
    print(" 下一步:")
    print("   # 冒烟测试 (100 并发 / 60s)")
    print("   python stress_test.py \\")
    print("     --api-keys-file test_keys.txt \\")
    print("     --max-concurrency 100 --duration 60")
    print()
    print(f"   # 全量压测 ({N} 并发)")
    print(f"   python stress_test.py \\")
    print(f"     --api-keys-file test_keys.txt \\")
    print(f"     --max-concurrency {N}")
    print()
    print(f"   # 混合场景")
    print(f"   python stress_test.py \\")
    print(f"     --api-keys-file test_keys.txt \\")
    print(f"     --max-concurrency {N} --scenario mixed")

    return 0


if __name__ == "__main__":
    sys.exit(main())
