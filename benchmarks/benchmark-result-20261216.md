# mini-redis — 基准与验收原始输出

> 本文件是各测试套件与基准脚本的**原样输出**，用于面试时「跑给我看」的佐证。
> 生成日期：2026-12-16。所有数字都是本机一次完整运行的真实输出，未经修饰。

## 运行环境

```
gcc (Ubuntu 13.3.0-6ubuntu2~24.04.1) 13.3.0
Python 3.12.3
redis-cli 7.0.15
Linux 6.6.87.2-microsoft-standard-WSL2
nproc=16
```

## 复现命令

```bash
make clean && make
make test        # M1 协议 + M2 过期 + M3 扩容/INFO，原生 socket 自测
make test-m0     # M0 epoll echo 压测（30 并发 x 40 轮 + 8 x 64KB）
make test-prod   # 慢客户端 2MB 堆积期并发 PING 延迟 + 冷 key 后台回收
python3 bench_alloc_counter.py   # argv 池分配计数器对比
bash tests/m1_interop_test.sh    # 真机 redis-cli 互操作（含 INFO）
bash tests/m2_interop_test.sh    # redis-cli TTL/过期互操作
```

---

## 编译

命令：`make clean && make`

```
cc -O2 -Wall -Wextra -Wpedantic -std=c11   -c -o src/server.o src/server.c
cc -O2 -Wall -Wextra -Wpedantic -std=c11   -c -o src/resp.o src/resp.c
cc -O2 -Wall -Wextra -Wpedantic -std=c11   -c -o src/dict.o src/dict.c
cc -O2 -Wall -Wextra -Wpedantic -std=c11 -o mini-redis src/server.o src/resp.o src/dict.o
cc -O2 -Wall -Wextra -Wpedantic -std=c11 -o echo-server src/echo_server.c
```

## M1 协议 + M2 过期 + M3 扩容/INFO（原生 socket 自测）

命令：`make test`

```
python3 tests/m1_resp_test.py --bin ./mini-redis
  PASS  PING -> +PONG
  PASS  PING arg -> bulk
  PASS  SET/GET roundtrip
  PASS  GET missing -> nil
  PASS  binary-safe value (\x00\xff)
  PASS  case-insensitive cmd, case-sensitive key
  PASS  HELLO -> ERR (redis-cli 6+ 回落路径)
  PASS  wrong arg count -> ERR
  PASS  pipeline 3-in-1 packet
  PASS  ECHO -> 原样回显（redis-cli --pipe 探活依赖）
  PASS  half packet (增量解析 NEED_MORE)
  PASS  30 concurrent x 20 ops
RESULT: 12/12 passed
[server] mini-redis RESP2 listening on 7781 (pid 421)
[server] stats: clients=42 commands=1217 expired=0
python3 tests/m2_expire_test.py --bin ./mini-redis
  PASS  DEL 存在的 key -> 1，随后 GET nil
  PASS  DEL 不存在的 key -> 0
  PASS  DEL 多 key -> 删除个数（含混搭不存在）
  PASS  EXPIRE 不存在的 key -> 0
  PASS  EXPIRE 非数字参数 -> ERR not an integer
  PASS  SET/EXPIRE/TTL 全链：TTL 落在 [N-1, N]
  PASS  TTL 无过期 -> -1
  PASS  TTL 不存在 key -> -2
  PASS  惰性过期：EXPIRE 1s 后 GET -> nil（key 被回收）
  PASS  惰性过期：EXPIRE 后 TTL -> -2（TTL 触发回收）
  PASS  SET 覆盖清掉过期：SET 后再 TTL -> -1
  PASS  EXPIRE k 0 -> 立即删除
  PASS  EXPIRE 覆盖旧过期（5 -> 50）
  PASS  过期 key 被 GET 回收后，可正常重新 SET
RESULT: 14/14 passed
python3 tests/m3_dict_resize_test.py --bin ./mini-redis
  PASS  写入 2000 key 跨越 5 次扩容后全部可读（无数据丢失）
  PASS  INFO keys 计数与写入数一致
  PASS  扩容后二进制安全 key 仍可取回
  PASS  扩容后覆盖写已有 key（更新而非新增）
  PASS  扩容后 DEL 命中与未命中语义正确
  PASS  扩容后过期表独立计数（expires 与 keys 分离）
RESULT: 6/6 passed
```

## M0 epoll echo 压测

命令：`make test-m0`

```
python3 tests/m0_echo_test.py --bin ./echo-server
mode=et concurrent=30 rounds=40 requests=1208 big_packets=8
PASS 1208/1208  FAIL 0  elapsed=0.25s
[server] echo-server ET on port 7777 (pid 461)
[server] stats: mode=et clients=39 echoed_bytes=2298128
```

## 生产化加固实测（慢客户端 + 定期过期）

命令：`make test-prod`

```
python3 tests/prod_hardening_verify.py --bin ./mini-redis

[1] 慢客户端 2MB 堆积期间的并发 PING 延迟
    A) 2MB SET 在途：耗时 22.4ms | 期间采样 191 次 | p50 0.29ms | p95 0.74ms
    B) 排空 2.00MB：采样 513 次 | p50 0.27ms | p95 0.43ms
    合计采样 704 次 | p50 0.28ms | p95 0.45ms | max 5.89ms
    判定：p95 0.45ms <= 20ms 阈值 → PASS

[2] 30 个冷 key（TTL=1s、写入后完全不访问）的后台回收
    写入后：keys=30 expires=30 expired_keys=0
    5s 后：keys=0 expires=0 expired_keys=30
    判定：PASS（冷 key 全部被后台回收）

========================================================
汇总：
  慢客户端堆积期并发 PING  p50 0.28ms / p95 0.45ms  PASS
  30 冷 key 5s 全回收      PASS
========================================================
```

## argv 池分配计数器

命令：`python3 bench_alloc_counter.py`

```
==================================================
 分配计数器对比（确定性指标，零噪声）
 负载：100000 x bulk SET (RESP *3, 3-arg)
==================================================

--- BEFORE (1993d22, malloc/free per cmd) ---
[before] build OK
[before] parse_mallocs=300009

--- AFTER (HEAD, argv arena pool) ---
[after] build OK
[after] pool_reallocs=3

==================================================
 BEFORE: 3 mallocs/cmd × 100000 cmds = ~300000 parse_mallocs
 AFTER:  ~1-4 reallocs total (pool initial growth), ~0 per cmd
==================================================
```

## redis-cli 互操作（M1）

命令：`bash tests/m1_interop_test.sh`

```
== redis-cli 版本 ==
redis-cli 7.0.15
== 1. PING ==
PONG
== 2. SET / GET ==
OK
world
== 3. GET 不存在的 key -> (nil) ==

== 4. HELLO 回落证据：redis-cli 6+ 自动握手（--verbose 显示发出的命令）==
PONG
== 5. 未实现命令 -> 干净报错不崩（MTGET 为例）==
ERR unknown command 'MTGET'

== 6. --pipe 批量 RESP ==
All data transferred. Waiting for the last reply...
Last reply received from server.
errors: 0, replies: 3
v2
== 7. INFO（第 8 条命令，text 格式 bulk）==
# Stats
keys:3
expires:0
total_commands_processed:13
expired_keys:0
connected_clients:10
instantaneous_qps:0
== 8. INFO 的 keys 计数与真实写入一致 ==
写入 2 个 cnt:* key 后 INFO 的 keys 字段：
keys:5
== server 日志 ==
mini-redis RESP2 listening on 7782 (pid 570)
```

## redis-cli TTL/过期互操作（M2）

命令：`bash tests/m2_interop_test.sh`

```
== 1. DEL：删除 -> 1，再 GET -> (nil) ==
1

== 2. DEL 不存在 -> (integer) 0 ==
0
== 3. EXPIRE 不存在 key -> (integer) 0 ==
0
== 4. SET + EXPIRE 10s + TTL（应在 9~10 且单调递减）==
1
10
9
== 5. TTL 无过期 -> -1，TTL 不存在 -> -2 ==
-2
-2
== 6. 惰性过期：EXPIRE 1s，sleep 后 GET -> (nil)、TTL -> -2 ==
1

-2
== 7. SET 覆盖清 TTL：SET -> EXPIRE -> SET -> TTL -> -1 ==
-1
== 8. EXPIRE k 0 -> 立即删除 ==
1

== server 日志 ==
mini-redis RESP2 listening on 7784 (pid 591)
```

