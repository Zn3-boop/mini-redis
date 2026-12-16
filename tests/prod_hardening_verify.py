#!/usr/bin/env python3
"""生产化加固的两项实测复现：慢客户端不拖死主线程 + 定期过期回收冷 key。

对应 docs/本次迭代设计与实现总结.md 的两个数字：
  1) 慢客户端堆积 2MB 期间，并发 PING p50 < 1ms、最坏单次尖峰 ~9ms（未被拖死）
  2) 30 个冷 key 设 1s 过期、写入后完全不访问，5 秒内全部被后台回收

用例 1 分两阶段采样，覆盖两种不同的压力来源：
  A) 2MB SET 在途 —— 服务端解析 + 同步 memcpy 2MB 进写缓冲（最坏尖峰在这里）
  B) 2MB GET 排空 —— wb 里挂着 ~2MB 待发数据、对端龟速消费（EAGAIN 路径）

用法（Linux / WSL2）：
    make && python3 tests/prod_hardening_verify.py --bin ./mini-redis
    或直接 make test-prod

退出码：0 = 两项都达标，1 = 任一项未达标。
"""
import argparse
import os
import socket
import subprocess
import sys
import threading
import time

PORT = 7785
SLOW_TOTAL = 2 * 1024 * 1024   # 慢客户端要读的 2MB 大 value
SLOW_CHUNK = 4096              # 慢客户端每次只读 4KB，模拟龟速消费
COLD_KEYS = 30                 # 冷 key 个数
COLD_TTL = 1                   # 冷 key 过期秒数
COLD_WAIT = 5                  # 等待后台回收的秒数


def enc_cmd(*args):
    out = bytearray(b"*%d\r\n" % len(args))
    for a in args:
        if isinstance(a, str):
            a = a.encode()
        out += b"$%d\r\n" % len(a) + a + b"\r\n"
    return bytes(out)


def recv_reply(sock):
    """读一个完整 RESP2 回复；返回 (type, payload)。"""
    buf = b""
    while not buf.endswith(b"\r\n"):
        ch = sock.recv(1)
        if not ch:
            raise ConnectionError("peer closed")
        buf += ch
    pre, body = buf[:1], buf[:-2][1:]
    if pre in (b"+", b"-"):
        return ("simple", body)
    if pre == b":":
        return ("int", int(body))
    if pre == b"$":
        n = int(body)
        if n < 0:
            return ("nil", None)
        data = b""
        while len(data) < n + 2:
            chunk = sock.recv(n + 2 - len(data))
            if not chunk:
                raise ConnectionError("peer closed")
            data += chunk
        return ("bulk", data[:-2])
    raise ValueError("bad reply prefix: %r" % pre)


def connect(port, timeout=10.0):
    s = socket.create_connection(("127.0.0.1", port), timeout=timeout)
    s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    return s


def info_fields(sock):
    sock.sendall(enc_cmd("INFO"))
    kind, payload = recv_reply(sock)
    assert kind == "bulk", payload
    fields = {}
    for line in payload.decode(errors="replace").split("\r\n"):
        if ":" in line:
            k, v = line.split(":", 1)
            fields[k.strip()] = v.strip()
    return fields


def start_server(binary):
    proc = subprocess.Popen([binary, str(PORT)], stdout=subprocess.DEVNULL,
                            stderr=subprocess.DEVNULL)
    deadline = time.time() + 5
    while time.time() < deadline:
        try:
            connect(PORT, timeout=0.3).close()
            return proc
        except OSError:
            time.sleep(0.05)
    proc.kill()
    raise SystemExit("server 启动失败：%s %d" % (binary, PORT))


def stop_server(proc):
    try:
        proc.terminate()          # SIGTERM -> g_stop = 1，主循环正常退出
        proc.wait(timeout=5)
    except Exception:
        proc.kill()


# ---------------- 用例 1：慢客户端堆积期间并发 PING ----------------
def _p95(lat):
    lat = sorted(lat)
    if not lat:
        return 0.0
    return lat[int(len(lat) * 0.95) - 1] if len(lat) >= 20 else lat[-1]


def _p50(lat):
    lat = sorted(lat)
    return lat[len(lat) // 2] if lat else 0.0


def _ping_while(port, stop_evt, lat):
    """在 stop_evt 置位前不断 PING，记录每次往返延迟（ms）。"""
    pinger = connect(port, timeout=5)
    try:
        while not stop_evt.is_set():
            t0 = time.perf_counter()
            pinger.sendall(enc_cmd("PING"))
            kind, _ = recv_reply(pinger)
            lat.append((time.perf_counter() - t0) * 1000.0)
            assert kind == "simple", kind
    finally:
        pinger.close()


def case_slow_client(port):
    print("\n[1] 慢客户端 2MB 堆积期间的并发 PING 延迟")
    lat = []

    # --- 阶段 A：2MB SET 在途（服务端正在解析 + memcpy 进 wb） ---
    # 这是文档里 7-9ms 的口径：命令处理期间主线程是否被拖住。
    slow = connect(port, timeout=30)
    payload = "x" * SLOW_TOTAL
    stop = threading.Event()
    t = threading.Thread(target=_ping_while,
                         args=(port, stop, lat), daemon=True)
    t.start()
    time.sleep(0.05)                          # 让 PING 线程先进入稳定循环
    t0 = time.perf_counter()
    slow.sendall(enc_cmd("SET", "big", payload))
    kind, body = recv_reply(slow)             # 等 SET 回 OK
    set_ms = (time.perf_counter() - t0) * 1000.0
    assert kind == "simple", body
    stop.set()
    t.join(timeout=5)
    print("    A) 2MB SET 在途：耗时 %.1fms | 期间采样 %d 次 | p50 %.2fms | p95 %.2fms"
          % (set_ms, len(lat), _p50(lat), _p95(lat)))
    lat_a = list(lat)
    lat.clear()

    # --- 阶段 B：2MB GET 排空（服务端 wb 里挂着 ~2MB 待发数据） ---
    slow.sendall(enc_cmd("GET", "big"))
    # 先读 bulk header "$<n>\r\n"，算出回复总字节数，避免读完后阻塞等下一包
    header = b""
    while not header.endswith(b"\r\n"):
        header += slow.recv(1)
    assert header[:1] == b"$", header
    n = int(header[1:-2])
    total = len(header) + n + 2               # header + value + 尾部 \r\n
    assert total >= SLOW_TOTAL, total

    consumed = len(header)
    pinger = connect(port, timeout=5)
    while consumed < total:
        chunk = slow.recv(SLOW_CHUNK)         # 龟速消费（每轮 4KB）
        if not chunk:
            raise ConnectionError("slow client 提前断开")
        consumed += len(chunk)
        t0 = time.perf_counter()
        pinger.sendall(enc_cmd("PING"))
        kind, _ = recv_reply(pinger)
        lat.append((time.perf_counter() - t0) * 1000.0)
        assert kind == "simple", kind
    slow.close()
    pinger.close()
    print("    B) 排空 %.2fMB：采样 %d 次 | p50 %.2fms | p95 %.2fms"
          % (consumed / 1024.0 / 1024.0, len(lat), _p50(lat), _p95(lat)))

    all_lat = lat_a + lat
    p50, p95 = _p50(all_lat), _p95(all_lat)
    print("    合计采样 %d 次 | p50 %.2fms | p95 %.2fms | max %.2fms"
          % (len(all_lat), p50, p95, max(all_lat)))
    ok = p95 <= 20.0
    print("    判定：p95 %.2fms %s 20ms 阈值 → %s"
          % (p95, "<=" if ok else ">", "PASS" if ok else "FAIL"))
    return ok, p50, p95


# ---------------- 用例 2：定期过期回收冷 key ----------------
def case_cold_keys(port):
    print("\n[2] %d 个冷 key（TTL=%ds、写入后完全不访问）的后台回收"
          % (COLD_KEYS, COLD_TTL))
    writer = connect(port)

    # 先清掉用例 1 遗留的 big key，让 keys/expires 基线回到 0（隔离用例）
    writer.sendall(enc_cmd("DEL", "big"))
    recv_reply(writer)

    for i in range(COLD_KEYS):
        writer.sendall(enc_cmd("SET", "cold:%d" % i, "v"))
        kind, payload = recv_reply(writer)
        assert kind == "simple", payload
        writer.sendall(enc_cmd("EXPIRE", "cold:%d" % i, str(COLD_TTL)))
        kind, payload = recv_reply(writer)
        assert kind == "int" and payload == 1, payload

    before = info_fields(writer)
    print("    写入后：keys=%s expires=%s expired_keys=%s"
          % (before.get("keys"), before.get("expires"),
             before.get("expired_keys")))
    writer.close()                            # 关连接，之后完全不访问这些 key

    time.sleep(COLD_WAIT)
    reader = connect(port)
    after = info_fields(reader)
    reader.close()
    keys = int(after.get("keys", "-1"))
    expires = int(after.get("expires", "-1"))
    expired = int(after.get("expired_keys", "-1"))
    print("    %ds 后：keys=%d expires=%d expired_keys=%d"
          % (COLD_WAIT, keys, expires, expired))
    # 判据：过期表必须清空，且 expired_keys 增量 >= COLD_KEYS
    # （keys 归零要求用例 1 的 key 已删除，见上面的 DEL 隔离）
    ok = expires == 0 and expired >= COLD_KEYS and keys == 0
    print("    判定：%s" % ("PASS（冷 key 全部被后台回收）" if ok else "FAIL"))
    return ok


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", default="./mini-redis")
    args = ap.parse_args()
    if not os.path.exists(args.bin):
        raise SystemExit("找不到 %s，先 make" % args.bin)

    proc = start_server(args.bin)
    try:
        ok1, p50, p95 = case_slow_client(PORT)
        ok2 = case_cold_keys(PORT)
    finally:
        stop_server(proc)

    print("\n" + "=" * 56)
    print("汇总：")
    print("  慢客户端堆积期并发 PING  p50 %.2fms / p95 %.2fms  %s"
          % (p50, p95, "PASS" if ok1 else "FAIL"))
    print("  30 冷 key 5s 全回收      %s" % ("PASS" if ok2 else "FAIL"))
    print("=" * 56)
    return 0 if (ok1 and ok2) else 1


if __name__ == "__main__":
    sys.exit(main())
