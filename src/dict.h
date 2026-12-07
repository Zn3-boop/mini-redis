#ifndef MINI_REDIS_DICT_H
#define MINI_REDIS_DICT_H

#include <stddef.h>

/* === SDS：Simple Dynamic String，头部直接存长度 ===
 * 原生 C 字符串靠 '\0' 结尾，strlen 要从头扫到尾 O(n)。
 * SDS 在头部缓存 len：取长度 O(1)，比较/哈希也不用反复 strlen。
 * 这里用于 dict 的 key——key 是最热路径（每次 get/set/del 都要算哈希、比长度）。
 * 内存布局：[sds 头][key 字符串 + '\0']，sds 本身即指向 buf 的指针。 */
typedef struct sds {
    size_t len;    /* 已用长度（不含 '\0'），O(1) 直接读 */
    size_t cap;    /* 分配容量（不含头，含 '\0'） */
    char   buf[];  /* 柔性数组，紧跟头部 */
} sds;

/* 极简哈希表：链地址法 + djb2，键用 SDS（头部存长度），值二进制安全。 */

typedef struct {
    char *data;
    size_t len;
} DbValue;

typedef struct DictNode {
    sds    *key;   /* SDS 键：O(1) 取长度，比较用 memcmp */
    DbValue val;
    struct DictNode *next;
} DictNode;

typedef struct {
    DictNode **buckets;
    size_t     nbuckets;
    size_t     count;
} Dict;

void dict_init(Dict *d);
int  dict_set(Dict *d, const char *key, const char *data, size_t len); /* 0 ok, -1 oom */
int  dict_get(const Dict *d, const char *key, DbValue *out);           /* 0 found, -1 miss */
int  dict_del(Dict *d, const char *key);                               /* 0 deleted, -1 miss */
void dict_free(Dict *d);

#endif