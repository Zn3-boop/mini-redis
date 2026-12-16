CC      ?= gcc
CFLAGS  ?= -O2 -Wall -Wextra -Wpedantic -std=c11
TARGET  := mini-redis
ECHO    := echo-server
SRCS    := src/server.c src/resp.c src/dict.c
OBJS    := $(SRCS:.c=.o)

# ASan 构建：-O1 + 帧指针，便于 AddressSanitizer 打出可读的调用栈。
# 用于复跑内存正确性结论（首个检出：过期表 strtoll 越界读，见 README「开发状态」）。
ASAN_CFLAGS ?= -O1 -g -Wall -Wextra -Wpedantic -std=c11 -fsanitize=address -fno-omit-frame-pointer
ASAN_OPTIONS ?= detect_leaks=0:halt_on_error=1:abort_on_error=1

.PHONY: all run test test-m0 test-m1 test-m2 test-m3 test-wb test-prod asan test-asan clean

all: $(TARGET) $(ECHO)

$(TARGET): $(OBJS)
	$(CC) $(CFLAGS) -o $@ $^

$(ECHO): src/echo_server.c
	$(CC) $(CFLAGS) -o $@ $<

run: $(TARGET)
	./$(TARGET) 7777

test: test-m1 test-m2 test-m3

test-m1: $(TARGET)
	python3 tests/m1_resp_test.py --bin ./$(TARGET)

test-m2: $(TARGET)
	python3 tests/m2_expire_test.py --bin ./$(TARGET)

# M3：自研哈希表扩容（负载因子 0.75 翻倍重建）+ INFO 命令
test-m3: $(TARGET)
	python3 tests/m3_dict_resize_test.py --bin ./$(TARGET)

# 写缓冲（EPOLLOUT 续发）路径的字节级完整性 —— SHA-256 校验大 value 不丢不错
test-wb: $(TARGET)
	python3 tests/wb_integrity_test.py --bin ./$(TARGET)

test-m0: $(ECHO)
	python3 tests/m0_echo_test.py --bin ./$(ECHO)

# 生产化加固的两项实测：慢客户端 2MB 堆积期并发 PING 延迟 + 30 冷 key 后台回收
test-prod: $(TARGET)
	python3 tests/prod_hardening_verify.py --bin ./$(TARGET)

# ASan 构建 + 冒烟：协议/过期/扩容负载下确认无内存错误（检出即非零退出）
# 注意：ASan 与普通构建的 .o 不可混用，因此每次都强制 clean 后重建。
asan:
	$(MAKE) clean
	$(MAKE) CFLAGS="$(ASAN_CFLAGS)" all

test-asan: asan
	ASAN_OPTIONS="$(ASAN_OPTIONS)" bash tests/asan_smoke.sh

clean:
	rm -f $(TARGET) $(ECHO) $(OBJS)