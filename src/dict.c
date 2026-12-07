#include "dict.h"
#include <stdlib.h>
#include <string.h>

#define DICT_INIT_BUCKETS 128

/* === SDS 辅助：头部存长度，O(1) 取 len，消除 strlen 的线性扫描 ===
 * 内存布局：[sds 头(len,cap)][buf...'\0']，sds 指针即指向头部。 */

/* 创建 SDS：复制 C 字符串 key（用入参 len 避免内部再 strlen 一次）。 */
static sds *sds_newlen(const char *s, size_t len) {
    sds *p = malloc(sizeof(sds) + len + 1);   /* 头 + 数据 + '\0' */
    if (!p) return NULL;
    p->len = len;
    p->cap = len + 1;
    memcpy(p->buf, s, len);
    p->buf[len] = '\0';
    return p;
}

static void sds_free(sds *p) {
    if (p) free(p);
}

/* === xxHash32（内联实现，无第三方依赖）===
 * 比 djb2 更快、雪崩性更好（djb2 是逐字符乘加，高位混淆弱）。
 * 注意：这是"可替换"实现——真要上生产需 profile 压测对比 QPS/延迟再定，
 * 不盲目认为"换了就一定更快"（先测后换）。 */
#define XXH_PRIME32_1 2654435761U
#define XXH_PRIME32_2 2246822519U
#define XXH_PRIME32_3 3266489917U
#define XXH_PRIME32_4 668265263U
#define XXH_PRIME32_5 374761393U

static unsigned int xxh32(const char *input, size_t len, unsigned int seed) {
    const unsigned char *p = (const unsigned char *)input;
    const unsigned char *end = p + len;
    unsigned int h;
    if (len >= 16) {
        const unsigned char *limit = end - 16;
        unsigned int v1 = seed + XXH_PRIME32_1 + XXH_PRIME32_2;
        unsigned int v2 = seed + XXH_PRIME32_2;
        unsigned int v3 = seed + 0;
        unsigned int v4 = seed - XXH_PRIME32_1;
        do {
#define XXH_ROUND(acc, lane) do { \
    acc += (lane) * XXH_PRIME32_2; \
    acc = (acc << 13) | (acc >> 19); \
    acc *= XXH_PRIME32_1; \
} while (0)
            unsigned int lane;
            memcpy(&lane, p, 4);      p += 4; XXH_ROUND(v1, lane);
            memcpy(&lane, p, 4);      p += 4; XXH_ROUND(v2, lane);
            memcpy(&lane, p, 4);      p += 4; XXH_ROUND(v3, lane);
            memcpy(&lane, p, 4);      p += 4; XXH_ROUND(v4, lane);
        } while (p <= limit);
        h = (v1 << 1) | (v1 >> 31);
        h += (v2 << 7) | (v2 >> 25);
        h += (v3 << 12) | (v3 >> 20);
        h += (v4 << 18) | (v4 >> 14);
    } else {
        h = seed + XXH_PRIME32_5;
    }
    h += (unsigned int)len;
    while (p + 4 <= end) {
        unsigned int lane;
        memcpy(&lane, p, 4);
        p += 4;
        h += lane * XXH_PRIME32_3;
        h = (h << 17) | (h >> 15);
        h *= XXH_PRIME32_4;
    }
    while (p < end) {
        h += (*p++) * XXH_PRIME32_5;
        h = (h << 11) | (h >> 21);
        h *= XXH_PRIME32_1;
    }
    h ^= h >> 15;
    h *= XXH_PRIME32_2;
    h ^= h >> 13;
    h *= XXH_PRIME32_3;
    h ^= h >> 16;
    return h;
}

/* 哈希入口：直接用 sds->len，不再 strlen（SDS 的核心收益之一） */
static size_t dict_hash(const sds *key) {
    return (size_t)xxh32(key->buf, key->len, 0);
}

void dict_init(Dict *d) {
    d->nbuckets = DICT_INIT_BUCKETS;
    d->count = 0;
    d->buckets = calloc(d->nbuckets, sizeof(*d->buckets));
}

/* 负载因子超 0.75 时翻倍重建 */
static int dict_rehash(Dict *d) {
    size_t nb = d->nbuckets * 2;
    DictNode **nbk = calloc(nb, sizeof(*nbk));
    if (!nbk) return -1;
    for (size_t i = 0; i < d->nbuckets; i++) {
        DictNode *n = d->buckets[i];
        while (n) {
            DictNode *next = n->next;
            size_t idx = dict_hash(n->key) % nb;
            n->next = nbk[idx];
            nbk[idx] = n;
            n = next;
        }
    }
    free(d->buckets);
    d->buckets = nbk;
    d->nbuckets = nb;
    return 0;
}

int dict_set(Dict *d, const char *key, const char *data, size_t len) {
    size_t klen = strlen(key);                 /* 只在入口算一次 */
    size_t idx = xxh32(key, klen, 0) % d->nbuckets;
    for (DictNode *n = d->buckets[idx]; n; n = n->next) {
        /* SDS 比较：先比 O(1) 长度，再 memcmp（比 strcmp 短路更快） */
        if (n->key->len == klen && memcmp(n->key->buf, key, klen) == 0) {
            char *nd = malloc(len);
            if (!nd) return -1;
            memcpy(nd, data, len);
            free(n->val.data);
            n->val.data = nd;
            n->val.len = len;
            return 0;
        }
    }
    DictNode *n = calloc(1, sizeof(*n));
    if (!n) return -1;
    n->key = sds_newlen(key, klen);
    n->val.data = malloc(len);
    if (!n->key || !n->val.data) {
        sds_free(n->key);
        free(n->val.data);
        free(n);
        return -1;
    }
    memcpy(n->val.data, data, len);
    n->val.len = len;
    n->next = d->buckets[idx];
    d->buckets[idx] = n;
    d->count++;
    if (d->count > d->nbuckets * 3 / 4) dict_rehash(d);
    return 0;
}

int dict_get(const Dict *d, const char *key, DbValue *out) {
    size_t klen = strlen(key);
    size_t idx = xxh32(key, klen, 0) % d->nbuckets;
    for (DictNode *n = d->buckets[idx]; n; n = n->next) {
        if (n->key->len == klen && memcmp(n->key->buf, key, klen) == 0) {
            if (out) {
                out->data = n->val.data;
                out->len = n->val.len;
            }
            return 0;
        }
    }
    return -1;
}

int dict_del(Dict *d, const char *key) {
    size_t klen = strlen(key);
    size_t idx = xxh32(key, klen, 0) % d->nbuckets;
    DictNode **pp = &d->buckets[idx];
    while (*pp) {
        if ((*pp)->key->len == klen && memcmp((*pp)->key->buf, key, klen) == 0) {
            DictNode *victim = *pp;
            *pp = victim->next;
            sds_free(victim->key);
            free(victim->val.data);
            free(victim);
            d->count--;
            return 0;
        }
        pp = &(*pp)->next;
    }
    return -1;
}

void dict_free(Dict *d) {
    for (size_t i = 0; i < d->nbuckets; i++) {
        DictNode *n = d->buckets[i];
        while (n) {
            DictNode *next = n->next;
            sds_free(n->key);
            free(n->val.data);
            free(n);
            n = next;
        }
    }
    free(d->buckets);
    d->buckets = NULL;
    d->nbuckets = d->count = 0;
}