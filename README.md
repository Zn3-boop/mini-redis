# mini-redis

用 C 从零实现的最小 Redis 兼容服务端。目标是**与真 Redis 互操作**：可以
直接用 `redis-cli` / `redis-benchmark` 连上来用，命令语义与 Redis 7.0.15
做过逐项对拍对齐。零第三方依赖，关键设计处均有代码注释与可复跑的验收脚本
（见 [测试](#测试) 一节）。

## 功能特性

### 协议层（RESP2）

- **RESP2 支持**：多 bulk 数组（`*3` / `$len`）与 **inline 命令**
  （`SET foo bar\r\n` 纯文本行，`redis-cli --pipe` 同款）
- **增量式解析器**，半包/粘包安全：数据不齐返回 `NEED_MORE` 等待下一个
  事件，一包多命令逐条执行；解析零拷贝（缓冲内改 `\r` 为 `\0`，
  `argv_len` 保留原始长度）
- **二进制安全**：value 可为任意字节序列（含 `\x00` / `\xff`）
- **命令名大小写不敏感、key 区分大小写**（对齐真 Redis）
- **未知命令干净报错** `-ERR unknown command ...`；`HELLO` 未实现，
  但 redis-cli 6+ 收到错误后自动回落 RESP2，互操作不受影响

### 数据结构

- **自研哈希表**（`dict`）：**xxHash32** + 链地址法，负载因子 >0.75 自动扩容，
  值二进制安全
- **SDS 键**：key 头部缓存长度（`sds`），取长度 O(1)，比较先比长度再 `memcmp`，
  消除热路径上的 `strlen`/`strcmp` 线性扫描
- **数据表与过期表分离**（对齐真 Redis `db->expires` 设计），删除路径
  两表成对维护

### 命令

| 命令 | 说明 |
|------|------|
| `PING [msg]` | 无参回 `PONG`；带参回显 bulk |
| `SET key value` | 写入；覆盖旧值并**清除该 key 的过期** |
| `GET key` | 读取；缺失/已过期返回 nil |
| `DEL key [key ...]` | 多 key 删除，返回实际删除个数 |
| `EXPIRE key seconds` | 设置过期；`0`/负数立即删除；非整数报错 |
| `TTL key` | 剩余秒数（毫秒四舍五入）；无过期 `-1`，不存在/已过期 `-2`（TTL 触发惰性回收） |
| `ECHO msg` | 原样回显（`redis-cli --pipe` 探活依赖） |
| `INFO` | 返回 keys/expires/累计命令数/过期数/连接数/当前 QPS |

命令调度采用**命令表 + 哈希 O(1) 路由**：每个命令一个 handler 登记进静态命令表
（带 `min_argc` 元数据），启动时加载进哈希；`dispatch` 以命令名 O(1) 查到 handler，
统一做参数校验后调用。新增命令只需写一个函数 + 表里加一行。

### 过期机制（惰性删除 + 定期抽样扫描）

**惰性删除**：GET / EXPIRE / TTL 入口前检查过期表，`expire_at <= now` 即同步删除
数据表 + 过期表记录。未过期 key 只多一次哈希探测，**零定时器**。

**定期抽样扫描**（对齐 Redis `activeExpireCycle`）：惰性删除覆盖不到
"过期后无人访问的冷 key"，故每轮主循环随机抽样检查约 20 个过期 key，
**过期比例 >25% 则循环再采样**，主动回收冷 key 内存。语义与真 Redis 对齐：
TTL 秒数四舍五入、`EXPIRE k 0` 立即删、`SET` 清 TTL、`EXPIRE` 覆盖旧过期。

### 网络模型

- Linux **epoll 事件循环**，单线程无锁（对齐真 Redis 架构）
- **ET 边沿触发 + 全量排空**：读到 `EAGAIN` 才算处理完，连接保留等待
  下一个事件（`EAGAIN ≠ EOF`，ET 编程的关键陷阱）
- **非阻塞 IO + 写事件驱动发送**：每个连接挂独立输出缓冲（`wb`），
  写满（`EAGAIN`）时把剩余数据存入 `wb` 并注册 `EPOLLOUT`，**立刻返回处理别的连接**；
  `EPOLLOUT` 到来再续发，发空撤销登记——**避免慢客户端拖死整个单线程服务**
- **协议层 argv 内存池**：`resp_parse` 每命令的 `argv[]`/`argv_len[]`/`se[]`
  从连接私有的重置式 arena 切配复用，消除逐命令 `malloc`/`free`；
  payload 仍零拷贝（只池化元数据数组）

## 快速开始

> 依赖：Linux / WSL2（epoll 为 Linux 专属），`gcc` + `make`；
> 互操作测试另需 `redis-cli`（`sudo apt install -y redis-tools`）。

```bash
make            # 编译 mini-redis（RESP 服务端）
make run        # ./mini-redis 7777
```

## 用法示例

```bash
./mini-redis 7777 &            # 启动服务端（默认端口 7777）
redis-cli -p 7777
```

```text
127.0.0.1:7777> ping
PONG
127.0.0.1:7777> set name mini-redis
OK
127.0.0.1:7777> get name
"mini-redis"
127.0.0.1:7777> expire name 10
(integer) 1
127.0.0.1:7777> ttl name
(integer) 9
127.0.0.1:7777> del name
(integer) 1
```

批量导入（inline 命令 + ECHO 探活，与真 Redis 行为一致）：

```bash
cat data.txt | redis-cli -p 7777 --pipe
```

## 测试

| 命令 | 内容 |
|------|------|
| `make test` | M1 协议（12 用例）+ M2 过期（14 用例）+ M3 扩容与 INFO（6 用例）原生 socket 自测，共 32/32 |
| `make test-wb` | 写缓冲（EPOLLOUT 续发）路径的**字节级完整性**：4MB 大 value + 两次大 bulk pipeline，SHA-256 校验不丢字节、不串序（4 用例，全套 36/36） |
| `make test-m0` | M0 epoll echo 压测回归（30 并发 × 40 轮） |
| `make test-prod` | 生产化加固实测：慢客户端 2MB 堆积期并发 PING 延迟 + 30 冷 key 后台回收（输出 p50/p95，p95 > 20ms 判 FAIL） |
| `make test-asan` | AddressSanitizer 构建 + 冒烟：协议/过期/2000-key 扩容负载下确认无内存错误，检出即非零退出 |
| `bash tests/m1_interop_test.sh` | 真机 redis-cli 互操作验收（含 INFO 计数核对） |
| `bash tests/m2_interop_test.sh` | redis-cli TTL/过期互操作验收 |
| `bash tests/pre_push_verify.sh` | 公开前一键验收 + 状态快照 |

### 基准验收记录

见 [`benchmarks/benchmark-result-20261216.md`](benchmarks/benchmark-result-20261216.md) —— 各套件的**原样输出**，
含运行环境（gcc / python / redis-cli 版本）、复现命令与完整日志，面试时可直接出示。

关键判定口径：

- **p50/p95 阈值**：`make test-prod` 以 p95 ≤ 20ms 为 PASS
- **哈希表扩容**：负载因子 0.75 触发翻倍重建
- **定期过期抽样**：每轮 20 key，过期率 > 25% 再采一轮，最多 16 轮（防霸占 CPU）

## 项目结构

```
src/server.c          epoll 事件循环 + 命令表哈希路由（8 个命令）+ 写事件驱动 + 定期过期扫描
src/resp.c/.h         RESP2 增量解析器（argv 内存池）+ 回复序列化
src/dict.c/.h         哈希表键空间（xxHash32 + SDS 键 + 链地址法 + 扩容）
src/echo_server.c     M0 底座：可切换 ET/LT 的 echo server（事件循环验证）
tests/                原生 socket 自测（python）+ redis-cli 互操作（shell）
bench_alloc_counter.py  argv 池分配计数器对比（确定性指标，可复跑）
```

## 开发状态

M0–M3 已完成：自测 36/36 全绿（M1 协议 12 + M2 过期 14 + M3 扩容/INFO 6
+ 写缓冲完整性 4），真机 redis-cli 互操作与 Redis 7.0.15 语义对拍对齐。
M4（AOF 持久化）、M5（`redis-benchmark` 对拍）规划中。
验收数据由 `tests/` 下的脚本直接产出（`make test-prod` 会打印 p50/p95）。

补上 `make test-wb` 后，写路径的两个真实缺陷被 ASan + SHA-256 断言当场揪出并修复
（此前只在延迟指标里"看起来正常"）：

- **过期表值未 NUL 结尾** → `strtoll` 越界读 1 字节（ASan 报 `heap-buffer-overflow`）。
  `set_expire` 改为连同结尾 `'\0'` 一起入库（数据表仍保持二进制安全，不受影响）。
- **wb 残留时新回复直写 fd** → pipeline + EAGAIN 下第 2 条回复插到第 1 条未发完的
  字节前面，客户端读到错位数据流。`conn_write` 改为：wb 非空时一律追加排队，
  由 `EPOLLOUT` 按序续发。

在 M2 基础上完成一轮**生产化加固**：

- **命令调度**：if-else 链 → 命令表 + 哈希 O(1) 路由，新增 `INFO`（共 8 个命令）
  共实现 8 条命令：`PING / SET / GET / DEL / EXPIRE / TTL / ECHO / INFO`；其中 7 条
  （PING/SET/GET/DEL/EXPIRE/TTL/INFO）与 redis-cli 7.0.15 交互结果对拍验证，`ECHO`
  由 Python 自测覆盖（`--pipe` 批量通道用它探活）。
- **写路径**：`poll` 原地等 → per-Conn 输出缓冲 + `EPOLLOUT` 事件驱动，慢客户端不再拖死主线程
- **过期**：惰性删除 → 惰性 + 定期抽样扫描（冷 key 内存主动回收）
- **性能**：协议层 argv 内存池、SDS 键（O(1) 取长度）、xxHash32 替换 djb2

## License

[MIT](LICENSE)