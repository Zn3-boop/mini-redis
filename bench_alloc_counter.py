#!/usr/bin/env python3
"""分配计数器对比：BEFORE vs AFTER，用 Python patch 避免 sed 转义问题"""
import subprocess, sys, os, time, signal

# 仓库根目录 = 本脚本所在目录（不写死 /mnt/d/mini-redis，clone 下来即可跑）
os.chdir(os.path.dirname(os.path.abspath(__file__)))
PORT = 7779
N_CMDS = 100000

def sh(cmd):
    r = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    return r.stdout + r.stderr

def patch_and_build(version):
    """version: 'before' or 'after'"""
    commit = "1993d22" if version == "before" else "HEAD"
    sh(f"git checkout {commit} -- src/resp.c src/resp.h src/server.c src/dict.c src/dict.h")
    sh("rm -f src/*.o mini-redis")

    counter_var = "g_parse_mallocs" if version == "before" else "g_pool_reallocs"
    label = "parse_mallocs" if version == "before" else "pool_reallocs"

    # --- patch resp.c ---
    with open("src/resp.c") as f:
        src = f.read()

    # 加全局计数器
    src = src.replace(
        "#include <string.h>",
        f"#include <string.h>\n\nsize_t {counter_var} = 0;",
        1
    )

    if version == "before":
        # 在每个解析路径 malloc 后加计数
        src = src.replace(
            "cmd->argv = malloc(sizeof(char *) * (size_t)argc);",
            "cmd->argv = malloc(sizeof(char *) * (size_t)argc); " + counter_var + "++;"
        )
        src = src.replace(
            "cmd->argv_len = malloc(sizeof(size_t) * (size_t)argc);",
            "cmd->argv_len = malloc(sizeof(size_t) * (size_t)argc); " + counter_var + "++;"
        )
        src = src.replace(
            "size_t *se = malloc(sizeof(size_t) * (size_t)argc * 2);",
            "size_t *se = malloc(sizeof(size_t) * (size_t)argc * 2); " + counter_var + "++;"
        )
    else:
        # pool_alloc 里的 realloc（池增长）
        src = src.replace(
            "char *np = realloc(rb->pool, ncap);",
            counter_var + "++; char *np = realloc(rb->pool, ncap);"
        )

    with open("src/resp.c", "w") as f:
        f.write(src)

    # --- patch server.c ---
    with open("src/server.c") as f:
        srv = f.read()

    dump_func = f'''
extern size_t {counter_var};
static void _dump_allocs(void) {{
    char b[64];
    int n = snprintf(b, sizeof b, "{label}=%zu\\n", {counter_var});
    write(2, b, n);
}}
'''

    # 在 #include "resp.h" 后插入
    srv = srv.replace(
        '#include "resp.h"',
        '#include "resp.h"\n#include <stdlib.h>\n#include <unistd.h>\n' + dump_func,
        1
    )

    # 在第一个 return 0; 前加 atexit
    srv = srv.replace(
        "    return 0;",
        "    atexit(_dump_allocs);\n    return 0;",
        1
    )

    with open("src/server.c", "w") as f:
        f.write(srv)

    # build
    build_out = sh("make -j4 2>&1")
    if "error:" in build_out:
        print(f"[{version}] BUILD FAILED:\n{build_out}")
        sys.exit(1)
    print(f"[{version}] build OK")

def run_workload(version):
    label = "parse_mallocs" if version == "before" else "pool_reallocs"
    stderr_file = f"/tmp/srv_{version}.txt"

    proc = subprocess.Popen(
        ["./mini-redis", str(PORT)],
        stderr=open(stderr_file, "w")
    )
    time.sleep(0.5)

    # 确认 server 起来了
    for _ in range(50):
        r = sh(f"redis-cli -p {PORT} PING")
        if "PONG" in r:
            break
        time.sleep(0.1)

    # 发负载
    sh(f"redis-benchmark -p {PORT} -t set -c 1 -n {N_CMDS} -q >/dev/null 2>&1")

    # 优雅关闭（SIGTERM 让 server 正常退出触发 atexit）
    proc.send_signal(signal.SIGTERM)
    proc.wait(timeout=5)
    time.sleep(0.3)

    # 读结果
    with open(stderr_file) as f:
        content = f.read()

    # 取最后一行包含 label 的（atexit 只触发一次，但保险起见）
    lines = [l for l in content.splitlines() if label in l]
    if lines:
        result = lines[-1]
        print(f"[{version}] {result}")
        return result
    else:
        print(f"[{version}] NO OUTPUT (stderr: {content[:200]})")
        return None

def restore():
    sh("git checkout HEAD -- src/resp.c src/resp.h src/server.c src/dict.c src/dict.h")
    sh("rm -f src/*.o mini-redis && make -j4 >/dev/null 2>&1")

# ==== main ====
print("=" * 50)
print(f" 分配计数器对比（确定性指标，零噪声）")
print(f" 负载：{N_CMDS} x bulk SET (RESP *3, 3-arg)")
print("=" * 50)

print("\n--- BEFORE (1993d22, malloc/free per cmd) ---")
try:
    patch_and_build("before")
    run_workload("before")

    print("\n--- AFTER (HEAD, argv arena pool) ---")
    patch_and_build("after")
    run_workload("after")
finally:
    # 本脚本会临时 git checkout 改写 src/ 并打补丁，必须无条件还原，
    # 否则中途异常会把脏源码留在工作区。
    print()
    restore()

print("=" * 50)
print(f" BEFORE: 3 mallocs/cmd × {N_CMDS} cmds = ~{N_CMDS * 3} parse_mallocs")
print(f" AFTER:  ~1-4 reallocs total (pool initial growth), ~0 per cmd")
print("=" * 50)
