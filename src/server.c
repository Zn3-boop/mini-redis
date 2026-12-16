/* mini-redis — 在 epoll + RESP2 + 写事件驱动 + 过期扫描 之上，重构命令调度层：
 *   dispatch 从 if-else 链改为"命令表 + 哈希 O(1) 路由"：
 *     - 每个命令一个 handler 函数，登记进 static 命令表（含 min_argc 元数据）；
 *     - init_command_table() 把命令表加载进 g_cmds 哈希（key=大写命令名，
 *       value=handler+min_argc 编码）；
 *     - dispatch 用命令名查哈希，O(1) 拿到 handler，统一做 argc 校验后调用。
 *   新增命令只需：写一个 cmd_xxx 函数 + 在命令表加一行，不用改 dispatch。
 * 命令：PING / SET / GET / DEL / EXPIRE / TTL / ECHO / INFO（大小写不敏感）。
 */
#define _POSIX_C_SOURCE 200809L
#include <arpa/inet.h>
#include <ctype.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#include "dict.h"
#include "resp.h"

#define DEFAULT_PORT   7777
#define MAX_EVENTS     1024
#define READ_CHUNK     8192
#define LISTEN_BACKLOG 512

/* 键空间：数据表 + 独立过期表（对齐真 Redis db->expires 设计）。
 * g_exp 的 value 是绝对过期时刻（ms）的十进制字符串。 */
static Dict g_db;
static Dict g_exp;
static Dict g_cmds;   /* 命令表哈希：key=大写命令名, value=CmdMeta(handler+min_argc) */
static volatile sig_atomic_t g_stop = 0;
static long g_clients = 0;
static long long g_commands = 0;
static long long g_expired = 0; /* 惰性过期实际删除的 key 数（stats 用） */

typedef struct Conn {
    int      fd;
    int      epfd;        /* 反向持有 epfd，便于改 EPOLLOUT 登记 */
    RespBuf  rb;          /* 读缓冲（请求半包） */
    RespBuf  wb;          /* 写缓冲（回复发不出去时暂存，EPOLLOUT 续发） */
    int      want_out;    /* 是否已注册 EPOLLOUT（避免重复 epoll_ctl MOD） */
    int      dead;
} Conn;

static void on_signal(int sig) { (void)sig; g_stop = 1; }

static int set_nonblock(int fd) {
    int fl = fcntl(fd, F_GETFL, 0);
    if (fl < 0) return -1;
    return fcntl(fd, F_SETFL, fl | O_NONBLOCK);
}

static int make_listener(int port) {
    int lfd = socket(AF_INET, SOCK_STREAM, 0);
    if (lfd < 0) { perror("socket"); return -1; }
    int one = 1;
    setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    struct sockaddr_in a;
    memset(&a, 0, sizeof a);
    a.sin_family = AF_INET;
    a.sin_addr.s_addr = htonl(INADDR_ANY);
    a.sin_port = htons((uint16_t)port);
    if (bind(lfd, (struct sockaddr *)&a, sizeof a) < 0) { perror("bind"); close(lfd); return -1; }
    if (listen(lfd, LISTEN_BACKLOG) < 0) { perror("listen"); close(lfd); return -1; }
    if (set_nonblock(lfd) < 0) { perror("fcntl"); close(lfd); return -1; }
    return lfd;
}

/* === 写事件驱动：写不出去就暂存进 wb 并注册 EPOLLOUT，绝不原地等 === */

/* 按 Conn 当前状态维护 epoll 登记：默认只监听 EPOLLIN(ET)，
 * 写缓冲还有残留时额外注册 EPOLLOUT。幂等，可反复调用。 */
static int conn_update_epoll(Conn *c) {
    uint32_t ev = EPOLLIN | EPOLLET;
    if (c->wb.len > 0) ev |= EPOLLOUT;
    struct epoll_event e = { .events = ev, .data.ptr = c };
    return epoll_ctl(c->epfd, EPOLL_CTL_MOD, c->fd, &e);
}

/* 尽力发送 len 字节。全部发完返回 0；发不完（EAGAIN）把剩余存进 wb、
 * 注册 EPOLLOUT 后立即返回 0（不阻塞，调用方继续处理别的连接）；
 * 硬错误返回 -1。 */
static int conn_write(Conn *c, const char *buf, size_t len) {
    /* 写缓冲还有残留：新回复必须排到残留字节后面，不能直接写 fd。
     * 否则 pipeline + EAGAIN 场景下，第 2 条回复会插到第 1 条未发完的
     * 字节前面，客户端读到的流直接错位（数据损坏）。
     * 统一追加进 wb，等 EPOLLOUT 时按序续发。 */
    if (c->wb.len > 0) {
        if (resp_append(&c->wb, buf, len) < 0) return -1;
        /* 兜底：wb 有残留就必须挂着 EPOLLOUT，否则这批字节永远不会被续发 */
        if (!c->want_out) {
            c->want_out = 1;
            if (conn_update_epoll(c) < 0) return -1;
        }
        return 0;
    }

    size_t off = 0;
    while (off < len) {
        ssize_t n = write(c->fd, buf + off, len - off);
        if (n > 0) { off += (size_t)n; continue; }
        if (n < 0 && errno == EINTR) continue;
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) break; /* 内核缓冲满 */
        return -1;                                                     /* 硬错误 */
    }
    if (off == len) {
        /* 本轮全发出去了。若之前因残留注册过 EPOLLOUT，这里撤销。 */
        if (c->wb.len == 0 && c->want_out) {
            c->want_out = 0;
            if (conn_update_epoll(c) < 0) return -1;
        }
        return 0;
    }
    /* 没发完：剩余字节追加进写缓冲，注册 EPOLLOUT，立刻返回 */
    if (resp_append(&c->wb, buf + off, len - off) < 0) return -1;
    if (!c->want_out) {
        c->want_out = 1;
        if (conn_update_epoll(c) < 0) return -1;
    }
    return 0;
}

/* EPOLLOUT 到来（或事件循环兜底）：续发 wb 残留；发空则撤销 EPOLLOUT。 */
static int conn_flush_wb(Conn *c) {
    size_t off = 0;
    while (off < c->wb.len) {
        ssize_t n = write(c->fd, c->wb.buf + off, c->wb.len - off);
        if (n > 0) { off += (size_t)n; continue; }
        if (n < 0 && errno == EINTR) continue;
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) break;
        return -1;
    }
    if (off > 0) resp_consume(&c->wb, off);
    if (c->wb.len == 0 && c->want_out) {
        c->want_out = 0;
        if (conn_update_epoll(c) < 0) return -1;
    }
    return 0;
}

static void conn_close(int epfd, Conn *c) {
    epoll_ctl(epfd, EPOLL_CTL_DEL, c->fd, NULL);
    close(c->fd);
    resp_free(&c->rb);
    resp_free(&c->wb);
    free(c);
}

/* === M2: 过期元数据 + 惰性过期 === */

static long long now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return (long long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

/* 严格数字参数：strtoll 且必须整体消费，否则 -1（对齐 Redis "not an integer" 报错） */
static int parse_ll_arg(const char *s, long long *out) {
    char *end = NULL;
    long long v = strtoll(s, &end, 10);
    if (end == s || *end != '\0') return -1;
    *out = v;
    return 0;
}

static void set_expire(const char *key, long long at_ms) {
    char buf[32];
    int n = snprintf(buf, sizeof buf, "%lld", at_ms);
    /* n + 1：把结尾 '\0' 一起存进过期表。
     * expire_if_needed 用 strtoll 解析，而 strtoll 要求 NUL 结尾；
     * 若只存 n 字节，strtoll 会越过分配区 1 字节读取（ASan 报 heap-buffer-overflow）。
     * 注意这与数据表不同：数据表是二进制安全的，不依赖结尾符。 */
    dict_set(&g_exp, key, buf, (size_t)n + 1);
}

/* 返回 1 = 已过期并删除（数据表+过期表成对清理）；0 = 有效或不存在 */
static int expire_if_needed(const char *key, long long now) {
    DbValue v;
    if (dict_get(&g_exp, key, &v) != 0) return 0;
    long long at = strtoll(v.data, NULL, 10);
    if (at > now) return 0;
    dict_del(&g_db, key);
    dict_del(&g_exp, key);
    g_expired++;
    return 1;
}

/* === 定期过期扫描：对齐 Redis activeExpireCycle 思路 ===
 * 惰性删除只覆盖"被访问到的 key"；冷 key 过期后无人访问会永久占内存。
 * 这里每轮主循环随机抽样一批 expires 表里的 key，过期的直接删；
 * 若抽样过期比例 > 25%，说明过期积压多，再采一轮（循环采样）。
 * 随机起点遍历桶数组，命中 key 就检查，凑够 SAMPLE 次或扫完为止。 */
#define EXPIRE_SCAN_SAMPLES 20
#define EXPIRE_SCAN_THRESHOLD 25   /* 抽样过期比例阈值(%) */

/* 抽样一轮：返回检查的 key 数和其中过期的 key 数 */
static void expire_scan_round(long long *checked, long long *expired) {
    *checked = 0;
    *expired = 0;
    if (g_exp.count == 0) return;

    long long now = now_ms();
    size_t nb = g_exp.nbuckets;
    size_t start = (size_t)rand() % nb;          /* 随机起点，避免固定热点 */
    for (size_t i = 0; i < nb && *checked < EXPIRE_SCAN_SAMPLES; i++) {
        size_t idx = (start + i) % nb;
        /* 遍历该桶链上的 key（快照式：删除不影响我们按 next 前进，
         * 但为稳妥，遇到删除就重新取桶头） */
        DictNode *n = g_exp.buckets[idx];
        while (n && *checked < EXPIRE_SCAN_SAMPLES) {
            char key[512];
            size_t klen = n->key->len;            /* SDS：O(1) 取长度，免 strlen */
            if (klen >= sizeof key) { n = n->next; continue; }
            memcpy(key, n->key->buf, klen);
            key[klen] = '\0';
            DictNode *next = n->next;
            (*checked)++;
            if (expire_if_needed(key, now)) (*expired)++;
            n = next;   /* expire_if_needed 可能已 free 当前节点，用 next 前进 */
        }
    }
}

/* 一次完整的定期扫描：抽样比例超阈值则循环采样（最多再扫 16 轮防霸占 CPU） */
static void active_expire_cycle(void) {
    for (int round = 0; round < 16; round++) {
        long long checked = 0, expired = 0;
        expire_scan_round(&checked, &expired);
        if (checked == 0) return;                 /* expires 空了 */
        long long pct = expired * 100 / checked;
        if (pct <= EXPIRE_SCAN_THRESHOLD) return; /* 过期不多，本轮结束 */
        /* 过期积压重，继续下一轮采样 */
    }
}

/* === 命令调度：命令表 + 哈希 O(1) 路由 ===
 * 每个命令一个 handler，登记进 static 命令表（含 min_argc 元数据）；
 * init_command_table() 把命令表加载进 g_cmds 哈希（key=大写命令名）。
 * dispatch 用命令名查哈希 O(1) 拿 handler，统一做 argc 校验后调用。
 * 新增命令只需：写一个 cmd_xxx 函数 + 在命令表加一行，不用改 dispatch。 */

/* 统一的参数个数报错（对齐 Redis 文案），name 传大写命令名 */
static void err_argc(RespOut *out, const char *name) {
    char msg[160];
    char lower[32];
    size_t i;
    for (i = 0; name[i] && i < sizeof lower - 1; i++)
        lower[i] = (char)tolower((unsigned char)name[i]);
    lower[i] = '\0';
    snprintf(msg, sizeof msg,
             "ERR wrong number of arguments for '%s' command", lower);
    resp_out_error(out, msg);
}

static void cmd_ping(RespCmd *cmd, RespOut *out) {
    if (cmd->argc == 1)
        resp_out_simple(out, "PONG");
    else if (cmd->argc == 2)
        resp_out_bulk(out, cmd->argv[1], cmd->argv_len[1]);
    else
        err_argc(out, "PING");
}

static void cmd_set(RespCmd *cmd, RespOut *out) {
    if (dict_set(&g_db, cmd->argv[1], cmd->argv[2], cmd->argv_len[2]) == 0) {
        dict_del(&g_exp, cmd->argv[1]);   /* SET 覆盖旧值并清除过期（真 Redis 语义） */
        resp_out_simple(out, "OK");
    } else {
        resp_out_error(out, "ERR out of memory");
    }
}

static void cmd_get(RespCmd *cmd, RespOut *out) {
    long long now = now_ms();
    if (expire_if_needed(cmd->argv[1], now)) {   /* 惰性过期 */
        resp_out_nil(out);
        return;
    }
    DbValue v;
    if (dict_get(&g_db, cmd->argv[1], &v) == 0)
        resp_out_bulk(out, v.data, v.len);
    else
        resp_out_nil(out);
}

static void cmd_del(RespCmd *cmd, RespOut *out) {
    long long deleted = 0;
    for (size_t i = 1; i < cmd->argc; i++) {
        if (dict_del(&g_db, cmd->argv[i]) == 0) {
            dict_del(&g_exp, cmd->argv[i]);
            deleted++;
        }
    }
    resp_out_integer(out, deleted);
}
static void cmd_expire(RespCmd *cmd, RespOut *out) {
    long long seconds;
    if (parse_ll_arg(cmd->argv[2], &seconds) != 0) {
        resp_out_error(out, "ERR value is not an integer or out of range");
        return;
    }
    long long now = now_ms();
    expire_if_needed(cmd->argv[1], now);   /* 先回收已过期残留，key 不存在才回 0 */
    if (dict_get(&g_db, cmd->argv[1], NULL) != 0) {
        resp_out_integer(out, 0);
        return;
    }
    if (seconds <= 0) {                    /* EXPIRE k 0/负数 = 立即删除 */
        dict_del(&g_db, cmd->argv[1]);
        dict_del(&g_exp, cmd->argv[1]);
        resp_out_integer(out, 1);
        return;
    }
    set_expire(cmd->argv[1], now + seconds * 1000);
    resp_out_integer(out, 1);
}

static void cmd_ttl(RespCmd *cmd, RespOut *out) {
    long long now = now_ms();
    expire_if_needed(cmd->argv[1], now);   /* TTL 也会触发惰性删除 */
    if (dict_get(&g_db, cmd->argv[1], NULL) != 0) {
        resp_out_integer(out, -2);
        return;
    }
    DbValue v;
    if (dict_get(&g_exp, cmd->argv[1], &v) != 0) {
        resp_out_integer(out, -1);         /* 无过期设置 */
        return;
    }
    long long rem = strtoll(v.data, NULL, 10) - now;
    if (rem <= 0) {
        dict_del(&g_db, cmd->argv[1]);
        dict_del(&g_exp, cmd->argv[1]);
        g_expired++;
        resp_out_integer(out, -2);
        return;
    }
    resp_out_integer(out, (rem + 500) / 1000); /* 毫秒→秒，四舍五入（真 Redis 同款） */
}

static void cmd_info(RespCmd *cmd, RespOut *out) {
    (void)cmd;
    /* 返回 text 格式统计：key 数、expires 数、累计命令/过期、当前 QPS。
     * QPS 用两次 INFO 之间的命令增量 ÷ 时间增量估算。
     *
     * 注意：prev_commands / prev_ms 是**进程级静态量**，不是 per-Conn，
     * 因此多连接下 instantaneous_qps 的语义是"最近两次任意连接调用 INFO 之间
     * 的全进程命令增量速率"——窗口由调用方决定，两个客户端交替 INFO 会互相
     * 挤占窗口，读数偏小/抖动。这与 Redis 的 instantaneous_ops_per_sec 不同
     * （后者按固定 100ms 周期采样，与调用方解耦）。单连接持续轮询 INFO 时
     * 语义清晰，本迭代按此口径使用，未做全局采样线程。 */
    static long long prev_commands = 0;
    static long long prev_ms = 0;
    long long now = now_ms();
    long long qps = 0;
    if (prev_ms != 0 && now > prev_ms) {
        qps = (g_commands - prev_commands) * 1000 / (now - prev_ms);
        if (qps < 0) qps = 0;
    }
    prev_commands = g_commands;
    prev_ms = now;
    char info[512];
    int n = snprintf(info, sizeof info,
                     "# Stats\r\n"
                     "keys:%zu\r\n"
                     "expires:%zu\r\n"
                     "total_commands_processed:%lld\r\n"
                     "expired_keys:%lld\r\n"
                     "connected_clients:%ld\r\n"
                     "instantaneous_qps:%lld\r\n",
                     g_db.count, g_exp.count,
                     g_commands, g_expired, g_clients, qps);
    resp_out_bulk(out, info, (size_t)n);
}

static void cmd_echo(RespCmd *cmd, RespOut *out) {
    /* redis-cli --pipe 的探活依赖 ECHO 原样回显 token */
    resp_out_bulk(out, cmd->argv[1], cmd->argv_len[1]);
}

/* 命令表条目：命令名（大写）+ handler + 最少参数个数（含命令名本身） */
typedef void (*CmdHandler)(RespCmd *, RespOut *);
typedef struct {
    const char *name;
    CmdHandler  handler;
    size_t      min_argc;
} CmdEntry;

/* 编码进 g_cmds value 的元数据（handler + min_argc，二进制安全） */
typedef struct {
    CmdHandler handler;
    size_t     min_argc;
} CmdMeta;

static const CmdEntry g_cmd_table[] = {
    { "PING",   cmd_ping,   1 },
    { "SET",    cmd_set,    3 },
    { "GET",    cmd_get,    2 },
    { "DEL",    cmd_del,    2 },   /* DEL 可变参数，最少 1 个 key */
    { "EXPIRE", cmd_expire, 3 },
    { "TTL",    cmd_ttl,    2 },
    { "ECHO",   cmd_echo,   2 },
    { "INFO",   cmd_info,   1 },
    { NULL, NULL, 0 }              /* 哨兵 */
};

/* 把命令表加载进 g_cmds 哈希。只在启动时调用一次，key 统一大写。 */
static void init_command_table(void) {
    for (const CmdEntry *e = g_cmd_table; e->name != NULL; e++) {
        CmdMeta m = { .handler = e->handler, .min_argc = e->min_argc };
        dict_set(&g_cmds, e->name, (const char *)&m, sizeof m);
    }
}

static void dispatch(RespCmd *cmd, RespOut *out) {
    if (cmd->argc == 0) return;
    char name[32];
    size_t nlen = strlen(cmd->argv[0]);
    if (nlen >= sizeof name) {           /* 超长命令名按未知命令处理 */
        resp_out_error(out, "ERR unknown command");
        return;
    }
    for (size_t i = 0; i < nlen; i++)    /* 命令名统一大写（大小写不敏感） */
        name[i] = (char)toupper((unsigned char)cmd->argv[0][i]);
    name[nlen] = '\0';

    DbValue v;
    if (dict_get(&g_cmds, name, &v) != 0) {          /* O(1) 哈希路由 */
        char msg[160];
        snprintf(msg, sizeof msg, "ERR unknown command '%s'", cmd->argv[0]);
        resp_out_error(out, msg);
        return;
    }
    CmdMeta m;
    memcpy(&m, v.data, sizeof m);        /* 从 value 解出 handler + min_argc */
    if (cmd->argc < m.min_argc) {        /* 统一参数校验 */
        err_argc(out, name);
        return;
    }
    m.handler(cmd, out);                 /* 调用命令 handler */
}

/* === PART2: handle_conn + main 事件循环 === */

/* 读取网络数据 → 追加进连接缓冲 → 增量解析 → 逐命令分发回复。
 * ET 语义要求排空：必须循环 read 到 EAGAIN 才停，否则残留数据不再触发
 * EPOLLIN（边沿触发），大请求会卡死。每个 chunk 边读边解析，凑齐就发。 */
static void handle_conn(int epfd, Conn *c) {
    (void)epfd;
    char buf[READ_CHUNK];
    for (;;) {
        ssize_t n = read(c->fd, buf, sizeof buf);
        if (n == 0) { c->dead = 1; return; }              /* 对端关闭 */
        if (n < 0) {
            if (errno == EINTR) continue;
            if (errno == EAGAIN || errno == EWOULDBLOCK) return; /* 排空完成 */
            c->dead = 1;                                      /* 硬错误 */
            return;
        }
        /* n > 0：先追加进读缓冲 */
        if (resp_append(&c->rb, buf, (size_t)n) < 0) {
            c->dead = 1;
            return;
        }
        /* 把当前读缓冲里所有凑齐的命令解析并回复完 */
        for (;;) {
            RespCmd cmd;
            int r = resp_parse(&c->rb, &cmd);
            if (r == RESP_NEED_MORE) break;              /* 半包：等更多数据 */
            if (r == RESP_PROTOCOL_ERROR) { c->dead = 1; return; }
            if (cmd.argc == 0) {                          /* inline 空行：跳过 */
                resp_consume(&c->rb, cmd.consumed);
                continue;
            }
            g_commands++;
            RespOut out;
            resp_out_init(&out);
            dispatch(&cmd, &out);
            if (conn_write(c, out.buf, out.len) < 0) {
                c->dead = 1;
                resp_out_free(&out);
                return;
            }
            resp_out_free(&out);
            resp_consume(&c->rb, cmd.consumed);
        }
        /* 读缓冲已解析到半包或空，继续 read 排空内核缓冲（ET 必需） */
    }
}

int main(int argc, char **argv) {
    int port = DEFAULT_PORT;
    if (argc > 1) {
        char *end = NULL;
        long p = strtol(argv[1], &end, 10);
        if (end == argv[1] || *end != '\0' || p < 1 || p > 65535) {
            fprintf(stderr, "usage: %s [port=%d]\n", argv[0], DEFAULT_PORT);
            return 1;
        }
        port = (int)p;
    }

    signal(SIGINT, on_signal);
    signal(SIGTERM, on_signal);
    srand((unsigned)time(NULL));   /* 定期过期扫描的随机起点 */
    dict_init(&g_db);
    dict_init(&g_exp);
    dict_init(&g_cmds);
    init_command_table();          /* 命令表加载进哈希，dispatch O(1) 路由 */

    int lfd = make_listener(port);
    if (lfd < 0) return 1;
    int epfd = epoll_create1(EPOLL_CLOEXEC);
    if (epfd < 0) { perror("epoll_create1"); close(lfd); return 1; }

    struct epoll_event ev = { .events = EPOLLIN, .data.fd = lfd };
    if (epoll_ctl(epfd, EPOLL_CTL_ADD, lfd, &ev) < 0) { perror("epoll_ctl"); close(lfd); return 1; }

    fprintf(stderr, "mini-redis %s listening on %d (pid %d)\n",
            "RESP2", port, (int)getpid());

    struct epoll_event events[MAX_EVENTS];
    while (!g_stop) {
        int nfds = epoll_wait(epfd, events, MAX_EVENTS, 1000);
        if (nfds < 0) {
            if (errno == EINTR) continue;
            perror("epoll_wait");
            break;
        }
        for (int i = 0; i < nfds; i++) {
            int fd = events[i].data.fd;
            uint32_t evs = events[i].events;
            if (fd == lfd) {
                /* accept 队列排空（ET 要求） */
                for (;;) {
                    struct sockaddr_in ca;
                    socklen_t cl = sizeof ca;
                    int cfd = accept(lfd, (struct sockaddr *)&ca, &cl);
                    if (cfd < 0) {
                        if (errno == EINTR) continue;
                        break; /* EAGAIN 或硬错误 */
                    }
                    Conn *c = calloc(1, sizeof *c);
                    if (!c || set_nonblock(cfd) < 0) {
                        close(cfd);
                        free(c);
                        continue;
                    }
                    c->fd = cfd;
                    c->epfd = epfd;
                    struct epoll_event ce = { .events = EPOLLIN | EPOLLET, .data.ptr = c };
                    if (epoll_ctl(epfd, EPOLL_CTL_ADD, cfd, &ce) < 0) {
                        close(cfd);
                        free(c);
                        continue;
                    }
                    g_clients++;
                }
                continue;
            }
            Conn *c = events[i].data.ptr;
            if (evs & EPOLLOUT) {
                /* 写缓冲可写了：续发残留，发空会自动撤销 EPOLLOUT 登记 */
                if (conn_flush_wb(c) < 0) c->dead = 1;
            }
            if (evs & (EPOLLIN | EPOLLRDHUP | EPOLLHUP | EPOLLERR)) {
                handle_conn(epfd, c);
            }
            if (c->dead) conn_close(epfd, c);
        }
        /* 定期过期扫描：挂在事件循环里，惰性删除之外主动回收冷 key。
         * epoll_wait 带 1000ms 超时，空闲时每秒至少跑一轮。 */
        active_expire_cycle();
    }

    close(epfd);
    close(lfd);
    fprintf(stderr, "stats: clients=%ld commands=%lld expired=%lld\n",
            g_clients, g_commands, g_expired);
    dict_free(&g_cmds);   /* 命令表哈希（value 是静态函数指针，free 只还桶和 key） */
    dict_free(&g_exp);
    dict_free(&g_db);
    return 0;
}