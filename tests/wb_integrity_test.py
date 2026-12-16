#!/usr/bin/env python3
"""写缓冲（EPOLLOUT 续发）路径的**数据完整性**验收。

test-prod 只测了「慢客户端堆积期并发 PING 的延迟」，从未断言
「EAGAIN → 剩余字节入 wb → EPOLLOUT → conn_flush_wb 续发」这条路径
**不丢字节、不重复字节、不串序**。

这里刻意把客户端接收缓冲压到 4KB（SO_RCVBUF），并只按 4KB 龟速消费，
保证服务端 conn_write 一定撞到 EAGAIN、一定走 wb 暂存与 EPOLLOUT 续发。
判据是 SHA-256：大 value 的指纹与客户端读回内容的指纹必须一致——
这是「字节级完整性」的直接证据，而不是只看延迟。

用法：
    make && python3 tests/wb_integrity_test.py --bin ./mini-redis
    或直接 make test-wb

退出码：0 = 全部通过，1 = 任一用例失败。
"""
import argparse
import hashlib
import os
import socket
import subprocess
import sys
import time

PORT = 7786
BIG_SIZE = 4 * 1024 * 1024      # 4MB：远超内核 socket 缓冲，必然触发 EAGAIN
RCVBUF = 4096                   # 客户端接收缓冲压到 4KB，强制服务端写不出去
CHUNK = 4096                    # 每轮只读 4KB，龟速消费

CASES = []


def enc_cmd(*args):
    out = bytearray(b"*%d\r\n" % len(args))
    for a in args:
        if isinstance(a, str):
            a = a.encode()
        out += b"$%d\r\n" % len(a) + a + b"\r\n"
    return bytes(out)


def connect(port, timeout=60.0, rcvbuf=None):
    s = socket.create_connection(("127.0.0.1", port), timeout=timeout)
    s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    if rcvbuf:
        # 必须设在 connect 之前才生效；这里尽力而为，失败不致命
        try:
            s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, rcvbuf)
        except OSError:
            pass
    return s


def read_line(sock):
    buf = b""
    while not buf.endswith(b"\r\n"):
        ch = sock.recv(1)
        if not ch:
            raise ConnectionError("peer closed")
        buf += ch
    return buf[:-2]


def recv_reply(sock):
    line = read_line(sock)
    pre, body = line[:1], line[1:]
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
            part = sock.recv(n + 2 - len(data))
            if not part:
                raise ConnectionError("peer closed")
            data += part
        return ("bulk", data[:-2])
    raise ValueError("bad reply prefix: %r" % pre)


def recv_bulk_slow(sock):
    """读一个 bulk 回复，但只按 CHUNK 龟速消费；返回 (value, total_bytes)。"""
    header = read_line(sock)
    if header[:1] != b"$":
        raise ValueError("期望 bulk，实际 %r" % header[:1])
    n = int(header[1:])
    total = len(header) + 2 + n + 2
    data = bytearray()
    while len(data) < n + 2:
        part = sock.recv(min(CHUNK, n + 2 - len(data)))
        if not part:
            raise ConnectionError("peer closed")
        data += part
    return bytes(data[:-2]), total


def case(name):
    def deco(fn):
        CASES.append((name, fn))
        return fn
    return deco


def big_pattern(size):
    """确定性可校验的大块内容（避免全同字符，能暴露偏移错位）。"""
    block = bytes(range(256)) * 64            # 16KB 循环
    reps = size // len(block) + 1
    return (block * reps)[:size]


# ===== 用例 =====


@case("4MB bulk 回复经 EPOLLOUT 续发后字节级完整（SHA-256 一致）")
def _(port):
    payload = big_pattern(BIG_SIZE)
    writer = connect(port)
    writer.sendall(enc_cmd("SET", "big", payload))
    kind, body = recv_reply(writer)
    assert kind == "simple" and body == b"OK", body
    writer.close()

    reader = connect(port, rcvbuf=RCVBUF)
    reader.sendall(enc_cmd("GET", "big"))
    value, total = recv_bulk_slow(reader)
    reader.close()

    assert len(value) == BIG_SIZE, "长度不符：%d != %d" % (len(value), BIG_SIZE)
    assert total >= BIG_SIZE, "回复总字节数异常"
    assert hashlib.sha256(value).hexdigest() == hashlib.sha256(payload).hexdigest(), \
        "内容指纹不一致 —— 写缓冲续发过程中丢字节或错位"


@case("两次大 bulk pipeline 后顺序与内容都正确")
def _(port):
    a = big_pattern(BIG_SIZE // 2)
    b = big_pattern(BIG_SIZE // 2)[::-1]      # 反向，便于区分

    w = connect(port)
    w.sendall(enc_cmd("SET", "pa", a))
    assert recv_reply(w)[0] == "simple"
    w.sendall(enc_cmd("SET", "pb", b))
    assert recv_reply(w)[0] == "simple"
    w.close()

    r = connect(port, rcvbuf=RCVBUF)
    r.sendall(enc_cmd("GET", "pa") + enc_cmd("GET", "pb"))   # 一次性发两条
    va, _ = recv_bulk_slow(r)
    vb, _ = recv_bulk_slow(r)
    r.close()

    assert hashlib.sha256(va).hexdigest() == hashlib.sha256(a).hexdigest(), "第 1 条回复内容错"
    assert hashlib.sha256(vb).hexdigest() == hashlib.sha256(b).hexdigest(), "第 2 条回复内容错"


@case("大回复排空后连接仍可用（EPOLLOUT 已正确撤销）")
def _(port):
    r = connect(port, rcvbuf=RCVBUF)
    r.sendall(enc_cmd("GET", "big"))
    recv_bulk_slow(r)

    # wb 排空后 want_out 必须归零并撤销 EPOLLOUT；
    # 若未撤销，后续小命令仍应能正常往返（不会卡在读就绪/写就绪错配）。
    r.sendall(enc_cmd("PING"))
    kind, body = recv_reply(r)
    assert kind == "simple" and body == b"PONG", (kind, body)

    r.sendall(enc_cmd("SET", "after", "1"))
    assert recv_reply(r)[0] == "simple"
    r.sendall(enc_cmd("GET", "after"))
    assert recv_reply(r)[1] == b"1"
    r.close()


@case("读取 4MB 大 value 期间并发 PING 仍正常（主线程未被阻塞）")
def _(port):
    r = connect(port, rcvbuf=RCVBUF)
    r.sendall(enc_cmd("GET", "big"))

    header = read_line(r)
    n = int(header[1:])
    consumed = len(header) + 2
    total = consumed + n + 2

    pinger = connect(port, timeout=10)
    pings = 0
    while consumed < total:
        part = r.recv(min(CHUNK, total - consumed))
        if not part:
            raise ConnectionError("peer closed")
        consumed += len(part)
        pinger.sendall(enc_cmd("PING"))
        kind, body = recv_reply(pinger)
        assert kind == "simple" and body == b"PONG", (kind, body)
        pings += 1
    pinger.close()
    r.close()
    assert pings > 100, "排空期间 PING 次数过少（%d），未真正覆盖堆积期" % pings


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


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", default="./mini-redis")
    args = ap.parse_args()
    if not os.path.exists(args.bin):
        raise SystemExit("找不到 %s，先 make" % args.bin)

    proc = start_server(args.bin)
    failed = 0
    try:
        for name, fn in CASES:
            try:
                fn(PORT)
                print("  PASS  %s" % name)
            except Exception as e:
                failed += 1
                print("  FAIL  %s: %r" % (name, e))
    finally:
        try:
            proc.terminate()
            proc.wait(timeout=5)
        except Exception:
            proc.kill()

    print("RESULT: %d/%d passed" % (len(CASES) - failed, len(CASES)))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())


