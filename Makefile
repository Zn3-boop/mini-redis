CC      ?= gcc
CFLAGS  ?= -O2 -Wall -Wextra -Wpedantic -std=c11
TARGET  := mini-redis
ECHO    := echo-server
SRCS    := src/server.c src/resp.c src/dict.c
OBJS    := $(SRCS:.c=.o)

.PHONY: all run test test-m0 test-m2 test-prod clean

all: $(TARGET) $(ECHO)

$(TARGET): $(OBJS)
	$(CC) $(CFLAGS) -o $@ $^

$(ECHO): src/echo_server.c
	$(CC) $(CFLAGS) -o $@ $<

run: $(TARGET)
	./$(TARGET) 7777

test: test-m1 test-m2

test-m1: $(TARGET)
	python3 tests/m1_resp_test.py --bin ./$(TARGET)

test-m2: $(TARGET)
	python3 tests/m2_expire_test.py --bin ./$(TARGET)

test-m0: $(ECHO)
	python3 tests/m0_echo_test.py --bin ./$(ECHO)

# 生产化加固的两项实测：慢客户端 2MB 堆积期并发 PING 延迟 + 30 冷 key 后台回收
test-prod: $(TARGET)
	python3 tests/prod_hardening_verify.py --bin ./$(TARGET)

clean:
	rm -f $(TARGET) $(ECHO) $(OBJS)