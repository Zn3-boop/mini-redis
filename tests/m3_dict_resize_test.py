#!/usr/bin/env python3
"""M3 验收：自研哈希表扩容（负载因子 0.75 翻倍重建）与 INFO 命令。

M1/M2 只验证了单 key 与少量 key 的语义，从未跨越扩容阈值。
扩容是全量重建（非渐进式 rehash），重建期间任何指针复用/重算错误都会静默丢 key，
因此这里用远超阈值的写入量做黑盒验证：写入 → 全量回读 → 计数核对。

DICT_INIT_BUCKETS=128，负载因子 0.75 ⇒ 在 97/194/388/776/1552 个 key 处各触发一次重建；
写 2000 个 key 会连续跨越 5 次扩容。
风格同 m1_resp_test.py / m2_expire_test.py。
"""
import argparse
import socket
import subprocess
import sys
import time

PORT = 7784
CASES = []

# 跨过全部 5 个扩容阈值
N_KEYS = 2000


def enc_cmd(*args):
    out = bytearray(b"*%d\r\n" % len(args))
    for a in args:
        if isinstance(a, str):
            a = a.encode()
        out += b"$%d\r\n" % len(a) + a + b"\r\n"
    return bytes(out)


def recv_reply(sock):
    def read_line():
        buf = b""
        while not buf.endswith(b"\r\n"):
            ch = sock.recv(1)
            if not ch:
                raise ConnectionError("peer closed")
            buf += ch
        return buf[:-2]

    line = read_line()
    pre, body = line[:1], line[1:]
    if pre == b"+":
        return ("simple", body)
    if pre == b"-":
        return ("err", body)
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


def connect():
    return socket.create_connection(("127.0.0.1", PORT), timeout=5)


def cmd(sock, *args):
    sock.sendall(enc_cmd(*args))
    return recv_reply(sock)


def case(name):
    def deco(fn):
        CASES.append((name, fn))
        return fn
    return deco


def info_field(sock, field):
    """从 INFO 的 text bulk 里取某个字段的值（如 keys / expires）。"""
    kind, payload = cmd(sock, "INFO")
    if kind != "bulk":
        raise AssertionError("INFO 应返回 bulk，实际 %r" % (kind,))
    text = payload.decode()
    for line in text.split("\r\n"):
        if line.startswith(field + ":"):
            return int(line.split(":", 1)[1])
    raise AssertionError("INFO 缺少字段 %s，原始输出：%r" % (field, text))


# ===== 用例 =====


@case("写入 2000 key 跨越 5 次扩容后全部可读（无数据丢失）")
def _():
    sock = connect()
    for i in range(N_KEYS):
        kind, _v = cmd(sock, "SET", "k:%d" % i, "v:%d" % i)
        assert kind == "simple", "SET 失败: %r" % (kind,)
    for i in range(N_KEYS):
        kind, val = cmd(sock, "GET", "k:%d" % i)
        assert kind == "bulk", "扩容后丢失 key k:%d（GET 返回 %r）" % (i, kind)
        assert val == b"v:%d" % i, "k:%d 值错乱: %r" % (i, val)
    sock.close()


@case("INFO keys 计数与写入数一致")
def _():
    sock = connect()
    assert info_field(sock, "keys") == N_KEYS, "keys 计数与实际写入不符"
    sock.close()


@case("扩容后二进制安全 key 仍可取回")
def _():
    sock = connect()
    raw = b"bin\x00key\xff"
    sock.sendall(enc_cmd("SET", raw, b"v"))
    recv_reply(sock)
    sock.sendall(enc_cmd("GET", raw))
    kind, val = recv_reply(sock)
    assert kind == "bulk" and val == b"v", "二进制 key 取回失败: %r %r" % (kind, val)
    sock.close()


@case("扩容后覆盖写已有 key（更新而非新增）")
def _():
    sock = connect()
    before = info_field(sock, "keys")
    kind, _v = cmd(sock, "SET", "k:0", "overwritten")
    assert kind == "simple"
    assert info_field(sock, "keys") == before, "覆盖写不应改变 keys 计数"
    kind, val = cmd(sock, "GET", "k:0")
    assert val == b"overwritten", "覆盖写失败: %r" % (val,)
    sock.close()


@case("扩容后 DEL 命中与未命中语义正确")
def _():
    sock = connect()
    before = info_field(sock, "keys")
    kind, n = cmd(sock, "DEL", "k:1")
    assert kind == "int" and n == 1, "DEL 已存在 key 应返回 1，实际 %r" % (n,)
    assert info_field(sock, "keys") == before - 1, "DEL 命中后 keys 计数未减"
    kind, n = cmd(sock, "DEL", "k:1")
    assert kind == "int" and n == 0, "DEL 已删除 key 应返回 0，实际 %r" % (n,)
    assert info_field(sock, "keys") == before - 1, "DEL 未命中不应改变 keys 计数"
    sock.close()


@case("扩容后过期表独立计数（expires 与 keys 分离）")
def _():
    sock = connect()
    kind, _v = cmd(sock, "EXPIRE", "k:2", "100")
    assert kind == "int" and _v == 1, "EXPIRE 失败"
    assert info_field(sock, "expires") == 1, "expires 计数应为 1"
    kind, ttl = cmd(sock, "TTL", "k:2")
    assert kind == "int" and ttl > 0, "TTL 应返回正数，实际 %r" % (ttl,)
    sock.close()


def main():
    global PORT
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", default="./mini-redis")
    ap.add_argument("--port", type=int, default=PORT)
    ap.add_argument("--final-sleep", type=float, default=0)
    args = ap.parse_args()

    PORT = args.port

    proc = subprocess.Popen([args.bin, str(PORT)], stderr=subprocess.DEVNULL)
    time.sleep(0.2)

    failed = 0
    for name, fn in CASES:
        try:
            fn()
            print("  PASS  %s" % name)
        except Exception as e:
            failed += 1
            print("  FAIL  %s: %r" % (name, e))

    proc.send_signal(subprocess.signal.SIGTERM)
    proc.wait(timeout=5)
    if args.final_sleep:
        time.sleep(args.final_sleep)

    print("RESULT: %d/%d passed" % (len(CASES) - failed, len(CASES)))
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
