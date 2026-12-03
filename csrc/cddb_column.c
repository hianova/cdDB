#define _POSIX_C_SOURCE 200809L
#include "cddb.h"
#include <stdlib.h>
#include <string.h>
#include <sys/types.h>

static char *col_strdup(const char *s, size_t n) {
    char *out = (char *)malloc(n + 1u);
    if (!out) return NULL;
    if (n > 0u && s) memcpy(out, s, n);
    out[n] = '\0';
    return out;
}

static uint64_t hash_str_fnv(const char *s) {
    uint64_t h = 14695981039346656037ULL;
    for (const unsigned char *p = (const unsigned char *)s; *p; p++) {
        h ^= (uint64_t)*p;
        h *= 1099511628211ULL;
    }
    return h;
}

static inline size_t shard_idx_u64(uint64_t key) {
    uint64_t x = (key ^ (key >> 30)) * 0xBF58476D1CE4E5B9ULL;
    x ^= x >> 27;
    return (size_t)(x & (CDDB_DIR_SHARDS - 1u));
}

/* =========================================================================
 * Paged CoW Column (cddb_page_t & cddb_col_t)
 * ========================================================================= */
static cddb_page_t *page_alloc(cddb_col_kind_t kind, size_t cap) {
    cddb_page_t *p = (cddb_page_t *)calloc(1u, sizeof(cddb_page_t));
    if (!p) return NULL;
    atomic_init(&p->refcnt, 1u);
    p->kind = kind;
    if (cap > 0u) {
        size_t esz = (kind == CDDB_COL_U32) ? sizeof(uint32_t)
                   : (kind == CDDB_COL_STR) ? sizeof(char *)
                                            : sizeof(cddb_blob_t);
        void *d = calloc(cap, esz);
        if (!d) { free(p); return NULL; }
        if (kind == CDDB_COL_U32) p->data.u32 = (uint32_t *)d;
        else if (kind == CDDB_COL_STR) p->data.str = (char **)d;
        else p->data.blob = (cddb_blob_t *)d;
        p->cap = cap;
        size_t vcap = (cap + 63u) / 64u;
        p->valid = (uint64_t *)calloc(vcap, sizeof(uint64_t));
        if (!p->valid) { free(d); free(p); return NULL; }
        p->valid_cap = vcap;
    }
    return p;
}

static cddb_page_t *page_retain(cddb_page_t *p) {
    if (p) atomic_fetch_add_explicit(&p->refcnt, 1u, memory_order_relaxed);
    return p;
}

static void page_release(cddb_page_t *p) {
    if (!p || atomic_fetch_sub_explicit(&p->refcnt, 1u, memory_order_acq_rel) != 1u) return;
    if (p->kind == CDDB_COL_U32) {
        free(p->data.u32);
    } else if (p->kind == CDDB_COL_STR) {
        for (size_t i = 0; i < p->len; i++) free(p->data.str[i]);
        free(p->data.str);
    } else {
        for (size_t i = 0; i < p->len; i++) free(p->data.blob[i].ptr);
        free(p->data.blob);
    }
    free(p->valid);
    free(p);
}

static cddb_page_t *page_clone(const cddb_page_t *src) {
    size_t cap = src->cap ? src->cap : src->len;
    cddb_page_t *dst = page_alloc(src->kind, cap);
    if (!dst) return NULL;
    dst->len = src->len;
    if (src->valid_len > 0u) {
        if (src->valid_len > dst->valid_cap) {
            uint64_t *nv = (uint64_t *)realloc(dst->valid, src->valid_len * sizeof(uint64_t));
            if (!nv) { page_release(dst); return NULL; }
            dst->valid = nv;
            dst->valid_cap = src->valid_len;
        }
        memcpy(dst->valid, src->valid, src->valid_len * sizeof(uint64_t));
        dst->valid_len = src->valid_len;
    }
    if (src->kind == CDDB_COL_U32) {
        if (src->len > 0u) memcpy(dst->data.u32, src->data.u32, src->len * sizeof(uint32_t));
    } else if (src->kind == CDDB_COL_STR) {
        for (size_t i = 0; i < src->len; i++) {
            if (src->data.str[i]) {
                dst->data.str[i] = col_strdup(src->data.str[i], strlen(src->data.str[i]));
                if (!dst->data.str[i]) { page_release(dst); return NULL; }
            }
        }
    } else {
        for (size_t i = 0; i < src->len; i++) {
            if (src->data.blob[i].len > 0u && src->data.blob[i].ptr) {
                dst->data.blob[i].ptr = (uint8_t *)malloc(src->data.blob[i].len);
                if (!dst->data.blob[i].ptr) { page_release(dst); return NULL; }
                memcpy(dst->data.blob[i].ptr, src->data.blob[i].ptr, src->data.blob[i].len);
                dst->data.blob[i].len = src->data.blob[i].len;
            }
        }
    }
    return dst;
}

static bool page_ensure_len(cddb_page_t *p, size_t need_len) {
    if (need_len <= p->len) return true;
    if (need_len > p->cap) {
        size_t ncap = p->cap ? p->cap : 16u;
        while (ncap < need_len) ncap *= 2u;
        if (ncap > CDDB_PAGE_ROWS) ncap = CDDB_PAGE_ROWS;
        size_t esz = (p->kind == CDDB_COL_U32) ? sizeof(uint32_t)
                   : (p->kind == CDDB_COL_STR) ? sizeof(char *)
                                               : sizeof(cddb_blob_t);
        void *old_ptr = (p->kind == CDDB_COL_U32) ? (void *)p->data.u32
                      : (p->kind == CDDB_COL_STR) ? (void *)p->data.str
                                                  : (void *)p->data.blob;
        void *np = realloc(old_ptr, ncap * esz);
        if (!np) return false;
        memset((uint8_t *)np + p->cap * esz, 0, (ncap - p->cap) * esz);
        if (p->kind == CDDB_COL_U32) p->data.u32 = (uint32_t *)np;
        else if (p->kind == CDDB_COL_STR) p->data.str = (char **)np;
        else p->data.blob = (cddb_blob_t *)np;
        p->cap = ncap;
    }
    p->len = need_len;
    return true;
}

static bool page_set_valid(cddb_page_t *p, size_t idx, bool is_valid) {
    size_t blk = idx >> 6, bit = idx & 63u;
    if (blk >= p->valid_len) {
        if (!is_valid) return true;
        size_t nlen = blk + 1u;
        if (nlen > p->valid_cap) {
            size_t ncap = p->valid_cap ? p->valid_cap : 4u;
            while (ncap < nlen) ncap *= 2u;
            uint64_t *nv = (uint64_t *)realloc(p->valid, ncap * sizeof(uint64_t));
            if (!nv) return false;
            memset(nv + p->valid_cap, 0, (ncap - p->valid_cap) * sizeof(uint64_t));
            p->valid = nv;
            p->valid_cap = ncap;
        }
        p->valid_len = nlen;
    }
    if (is_valid) p->valid[blk] |= (1ULL << bit);
    else p->valid[blk] &= ~(1ULL << bit);
    return true;
}

bool cddb_page_is_valid(const cddb_page_t *p, size_t idx) {
    if (!p) return false;
    size_t blk = idx >> 6, bit = idx & 63u;
    return blk < p->valid_len && ((p->valid[blk] >> bit) & 1ULL) != 0ULL;
}

void cddb_col_init(cddb_col_t *col, cddb_col_kind_t kind) {
    if (!col) return;
    col->kind = kind;
    col->pages = NULL;
    col->num_pages = 0u;
    col->cap_pages = 0u;
    col->len = 0u;
}

bool cddb_col_init_with_capacity(cddb_col_t *col, cddb_col_kind_t kind, size_t rows) {
    cddb_col_init(col, kind);
    if (rows == 0u) return true;
    size_t np = (rows + CDDB_PAGE_ROWS - 1u) / CDDB_PAGE_ROWS;
    col->pages = (cddb_page_t **)calloc(np, sizeof(cddb_page_t *));
    if (!col->pages) return false;
    col->cap_pages = np;
    for (size_t i = 0; i < np; i++) {
        size_t pr = (i + 1u == np && (rows % CDDB_PAGE_ROWS) != 0u) ? (rows % CDDB_PAGE_ROWS) : CDDB_PAGE_ROWS;
        col->pages[i] = page_alloc(kind, pr);
        if (!col->pages[i]) { cddb_col_destroy(col); return false; }
        col->num_pages++;
    }
    return true;
}

void cddb_col_destroy(cddb_col_t *col) {
    if (!col) return;
    for (size_t i = 0; i < col->num_pages; i++) page_release(col->pages[i]);
    free(col->pages);
    col->pages = NULL;
    col->num_pages = 0u;
    col->cap_pages = 0u;
    col->len = 0u;
}

bool cddb_col_clone(cddb_col_t *dst, const cddb_col_t *src) {
    if (!dst || !src) return false;
    cddb_col_init(dst, src->kind);
    dst->len = src->len;
    if (src->num_pages == 0u) return true;
    dst->pages = (cddb_page_t **)calloc(src->num_pages, sizeof(cddb_page_t *));
    if (!dst->pages) return false;
    dst->cap_pages = src->num_pages;
    dst->num_pages = src->num_pages;
    for (size_t i = 0; i < src->num_pages; i++) dst->pages[i] = page_retain(src->pages[i]);
    return true;
}

static cddb_page_t *col_make_page_mut(cddb_col_t *col, size_t page_idx) {
    if (page_idx >= col->num_pages) {
        size_t need = page_idx + 1u;
        if (need > col->cap_pages) {
            size_t ncap = col->cap_pages ? col->cap_pages : 4u;
            while (ncap < need) ncap *= 2u;
            cddb_page_t **np = (cddb_page_t **)realloc(col->pages, ncap * sizeof(cddb_page_t *));
            if (!np) return NULL;
            memset(np + col->cap_pages, 0, (ncap - col->cap_pages) * sizeof(cddb_page_t *));
            col->pages = np;
            col->cap_pages = ncap;
        }
        while (col->num_pages <= page_idx) {
            cddb_page_t *p = page_alloc(col->kind, 0u);
            if (!p) return NULL;
            col->pages[col->num_pages++] = p;
        }
    }
    cddb_page_t *p = col->pages[page_idx];
    if (atomic_load_explicit(&p->refcnt, memory_order_acquire) > 1u) {
        cddb_page_t *cloned = page_clone(p);
        if (!cloned) return NULL;
        page_release(p);
        col->pages[page_idx] = cloned;
        p = cloned;
    }
    return p;
}

bool cddb_col_is_valid(const cddb_col_t *col, size_t idx) {
    if (!col) return false;
    size_t pi = idx / CDDB_PAGE_ROWS, off = idx % CDDB_PAGE_ROWS;
    return pi < col->num_pages && cddb_page_is_valid(col->pages[pi], off);
}

bool cddb_col_set_raw(cddb_col_t *col, size_t idx, uint32_t u32, const void *ptr, size_t len) {
    if (!col) return false;
    if (col->kind == CDDB_COL_STR && !ptr) return false;
    if (col->kind == CDDB_COL_BLOB && !ptr && len > 0u) return false;
    void *dup = NULL;
    if (col->kind == CDDB_COL_STR) {
        dup = col_strdup((const char *)ptr, len);
        if (!dup) return false;
    } else if (col->kind == CDDB_COL_BLOB && len > 0u) {
        dup = malloc(len);
        if (!dup) return false;
        memcpy(dup, ptr, len);
    }
    cddb_page_t *p = col_make_page_mut(col, idx / CDDB_PAGE_ROWS);
    size_t off = idx % CDDB_PAGE_ROWS;
    if (!p || !page_ensure_len(p, off + 1u) || !page_set_valid(p, off, true)) {
        free(dup);
        return false;
    }
    if (col->kind == CDDB_COL_U32) p->data.u32[off] = u32;
    else if (col->kind == CDDB_COL_STR) { free(p->data.str[off]); p->data.str[off] = (char *)dup; }
    else { free(p->data.blob[off].ptr); p->data.blob[off].ptr = (uint8_t *)dup; p->data.blob[off].len = len; }
    if (idx + 1u > col->len) col->len = idx + 1u;
    return true;
}

bool cddb_col_clear_slot(cddb_col_t *col, size_t idx) {
    if (!col || !cddb_col_is_valid(col, idx)) return true;
    cddb_page_t *p = col_make_page_mut(col, idx / CDDB_PAGE_ROWS);
    if (!p) return false;
    size_t off = idx % CDDB_PAGE_ROWS;
    if (off < p->len) {
        if (p->kind == CDDB_COL_U32) p->data.u32[off] = 0u;
        else if (p->kind == CDDB_COL_STR) { free(p->data.str[off]); p->data.str[off] = NULL; }
        else { free(p->data.blob[off].ptr); p->data.blob[off].ptr = NULL; p->data.blob[off].len = 0u; }
    }
    return page_set_valid(p, off, false);
}

const void *cddb_col_get_raw(const cddb_col_t *col, size_t idx) {
    if (!col) return NULL;
    size_t pi = idx / CDDB_PAGE_ROWS, off = idx % CDDB_PAGE_ROWS;
    if (pi >= col->num_pages) return NULL;
    const cddb_page_t *p = col->pages[pi];
    if (!cddb_page_is_valid(p, off) || off >= p->len) return NULL;
    if (col->kind == CDDB_COL_U32) return &p->data.u32[off];
    if (col->kind == CDDB_COL_STR) return p->data.str[off] ? &p->data.str[off] : NULL;
    return &p->data.blob[off];
}

size_t cddb_col_collect_valid_u32(const cddb_col_t *col, uint32_t **out_vals) {
    *out_vals = NULL;
    if (!col || col->kind != CDDB_COL_U32) return 0u;
    size_t total = cddb_col_aggregate(col, CDDB_AGG_COUNT).count;
    if (total == 0u) return 0u;
    uint32_t *buf = (uint32_t *)malloc(total * sizeof(uint32_t));
    if (!buf) return 0u;
    size_t w = 0u;
    for (size_t pi = 0; pi < col->num_pages; pi++) {
        const cddb_page_t *p = col->pages[pi];
        for (size_t i = 0; i < p->len && w < total; i++) {
            if (cddb_page_is_valid(p, i)) buf[w++] = p->data.u32[i];
        }
    }
    *out_vals = buf;
    return w;
}

size_t cddb_col_count_cmp(const cddb_col_t *col, dc_cmp_op_t op, uint32_t thresh) {
    if (!col || col->kind != CDDB_COL_U32) return 0u;
    size_t total = 0u;
    for (size_t i = 0; i < col->num_pages; i++) {
        const cddb_page_t *p = col->pages[i];
        if (p->len > 0u) total += dc_simd_count_cmp_u32(p->data.u32, p->len, p->valid, p->valid_len, op, thresh);
    }
    return total;
}

uint64_t cddb_col_sum_cmp(const cddb_col_t *col, dc_cmp_op_t op, uint32_t thresh) {
    if (!col || col->kind != CDDB_COL_U32) return 0ULL;
    uint64_t total = 0ULL;
    for (size_t i = 0; i < col->num_pages; i++) {
        const cddb_page_t *p = col->pages[i];
        if (p->len > 0u) total += dc_simd_sum_cmp_u32(p->data.u32, p->len, p->valid, p->valid_len, op, thresh);
    }
    return total;
}

size_t cddb_col_filter_cmp(
    const cddb_col_t *col, dc_cmp_op_t op, uint32_t thresh, uint32_t **out, size_t *cap) {
    if (!col || col->kind != CDDB_COL_U32 || !out || !cap) return 0u;
    size_t written = 0u, max_pl = 0u;
    for (size_t i = 0; i < col->num_pages; i++) {
        if (col->pages[i]->len > max_pl) max_pl = col->pages[i]->len;
    }
    if (max_pl == 0u) return 0u;
    uint32_t stack_buf[256];
    uint32_t *scratch = (max_pl <= 256u) ? stack_buf : (uint32_t *)malloc(max_pl * sizeof(uint32_t));
    if (!scratch) return 0u;
    for (size_t pi = 0; pi < col->num_pages; pi++) {
        const cddb_page_t *p = col->pages[pi];
        if (p->len == 0u) continue;
        size_t pw = dc_simd_filter_cmp_u32(p->data.u32, p->len, p->valid, p->valid_len, op, thresh, scratch, max_pl);
        if (pw > 0u) {
            if (written + pw > *cap) {
                size_t ncap = *cap ? *cap : 64u;
                while (ncap < written + pw) ncap *= 2u;
                uint32_t *no = (uint32_t *)realloc(*out, ncap * sizeof(uint32_t));
                if (!no) { if (scratch != stack_buf) free(scratch); return written; }
                *out = no;
                *cap = ncap;
            }
            uint32_t base = (uint32_t)(pi * CDDB_PAGE_ROWS);
            for (size_t j = 0; j < pw; j++) (*out)[written + j] = scratch[j] + base;
            written += pw;
        }
    }
    if (scratch != stack_buf) free(scratch);
    return written;
}

cddb_agg_out_t cddb_col_aggregate(const cddb_col_t *col, cddb_agg_op_t op) {
    cddb_agg_out_t res;
    memset(&res, 0, sizeof(res));
    res.op = op;
    if (!col || col->kind != CDDB_COL_U32) return res;
    if (op == CDDB_AGG_COUNT) {
        size_t cnt = 0u;
        for (size_t i = 0; i < col->num_pages; i++) {
            const cddb_page_t *p = col->pages[i];
            if (p->len > 0u) cnt += dc_simd_count_valid_u32(p->data.u32, p->len, p->valid, p->valid_len);
        }
        res.present = true;
        res.count = cnt;
        return res;
    }
    if (op == CDDB_AGG_SUM || op == CDDB_AGG_AVG) {
        size_t cnt = 0u;
        uint64_t sum = 0ULL;
        for (size_t i = 0; i < col->num_pages; i++) {
            const cddb_page_t *p = col->pages[i];
            if (p->len > 0u) {
                cnt += dc_simd_count_valid_u32(p->data.u32, p->len, p->valid, p->valid_len);
                sum += dc_simd_sum_cmp_u32(p->data.u32, p->len, p->valid, p->valid_len, DC_CMP_GE, 0u);
            }
        }
        if (cnt == 0u) return res;
        res.present = true;
        res.count = cnt;
        res.sum = sum;
        res.avg = (double)sum / (double)cnt;
        return res;
    }
    bool have = false;
    uint32_t best = (op == CDDB_AGG_MIN) ? UINT32_MAX : 0u;
    for (size_t i = 0; i < col->num_pages; i++) {
        const cddb_page_t *p = col->pages[i];
        if (p->len == 0u) continue;
        uint32_t m = 0u;
        bool ok = (op == CDDB_AGG_MIN) ? dc_simd_min_valid_u32(p->data.u32, p->len, p->valid, p->valid_len, &m)
                                       : dc_simd_max_valid_u32(p->data.u32, p->len, p->valid, p->valid_len, &m);
        if (ok) {
            if (!have) { best = m; have = true; }
            else if (op == CDDB_AGG_MIN && m < best) best = m;
            else if (op == CDDB_AGG_MAX && m > best) best = m;
        }
    }
    if (have) {
        res.present = true;
        res.min_val = best;
        res.max_val = best;
    }
    return res;
}

bool cddb_col_encode(const cddb_col_t *col, cddb_buf_t *out) {
    if (!col || !out || col->num_pages > UINT32_MAX) return false;
    if (!cddb_buf_push_u64(out, (uint64_t)col->len) || !cddb_buf_push_u32(out, (uint32_t)col->num_pages)) return false;
    for (size_t i = 0; i < col->num_pages; i++) {
        const cddb_page_t *p = col->pages[i];
        if (p->len > UINT32_MAX || p->valid_len > UINT32_MAX) return false;
        if (!cddb_buf_push_u32(out, (uint32_t)p->len)) return false;
        if (col->kind == CDDB_COL_U32) {
            for (size_t j = 0; j < p->len; j++) if (!cddb_buf_push_u32(out, p->data.u32[j])) return false;
        }
        if (!cddb_buf_push_u32(out, (uint32_t)p->valid_len)) return false;
        for (size_t j = 0; j < p->valid_len; j++) if (!cddb_buf_push_u64(out, p->valid[j])) return false;
        if (col->kind != CDDB_COL_U32) {
            for (size_t j = 0; j < p->len; j++) {
                if (!cddb_page_is_valid(p, j)) continue;
                if (col->kind == CDDB_COL_STR) {
                    const char *s = p->data.str[j] ? p->data.str[j] : "";
                    if (!cddb_buf_push_len_bytes(out, s, strlen(s))) return false;
                } else if (!cddb_buf_push_len_bytes(out, p->data.blob[j].ptr, p->data.blob[j].len)) return false;
            }
        }
    }
    return true;
}

bool cddb_col_decode(const uint8_t *buf, size_t buf_len, size_t *pos, cddb_col_kind_t kind, cddb_col_t *out) {
    cddb_col_init(out, kind);
    uint64_t len = 0ULL;
    uint32_t np = 0u;
    if (!cddb_read_u64(buf, buf_len, pos, &len) || !cddb_read_u32(buf, buf_len, pos, &np)) return false;
    if ((size_t)np > buf_len - *pos) return false;
    if (np > 0u) {
        out->pages = (cddb_page_t **)calloc((size_t)np, sizeof(cddb_page_t *));
        if (!out->pages) return false;
        out->cap_pages = (size_t)np;
    }
    for (uint32_t i = 0; i < np; i++) {
        uint32_t dlen = 0u, vlen = 0u;
        if (!cddb_read_u32(buf, buf_len, pos, &dlen)) goto fail;
        if (kind == CDDB_COL_U32 && (size_t)dlen > (buf_len - *pos) / 4u) goto fail;
        cddb_page_t *p = page_alloc(kind, (size_t)dlen);
        if (!p) goto fail;
        p->len = (size_t)dlen;
        out->pages[out->num_pages++] = p;
        if (kind == CDDB_COL_U32) {
            for (uint32_t j = 0; j < dlen; j++) if (!cddb_read_u32(buf, buf_len, pos, &p->data.u32[j])) goto fail;
        }
        if (!cddb_read_u32(buf, buf_len, pos, &vlen) || (size_t)vlen > (buf_len - *pos) / 8u) goto fail;
        if (vlen > p->valid_cap) {
            uint64_t *nv = (uint64_t *)realloc(p->valid, (size_t)vlen * sizeof(uint64_t));
            if (!nv) goto fail;
            p->valid = nv;
            p->valid_cap = (size_t)vlen;
        }
        p->valid_len = (size_t)vlen;
        for (uint32_t j = 0; j < vlen; j++) if (!cddb_read_u64(buf, buf_len, pos, &p->valid[j])) goto fail;
        if (kind != CDDB_COL_U32) {
            for (uint32_t j = 0; j < dlen; j++) {
                if (!cddb_page_is_valid(p, j)) continue;
                const uint8_t *raw = NULL;
                size_t rlen = 0u;
                if (!cddb_read_bytes(buf, buf_len, pos, &raw, &rlen)) goto fail;
                if (kind == CDDB_COL_STR) {
                    p->data.str[j] = col_strdup((const char *)raw, rlen);
                    if (!p->data.str[j]) goto fail;
                } else {
                    if (rlen > 0u) {
                        p->data.blob[j].ptr = (uint8_t *)malloc(rlen);
                        if (!p->data.blob[j].ptr) goto fail;
                        memcpy(p->data.blob[j].ptr, raw, rlen);
                    }
                    p->data.blob[j].len = rlen;
                }
            }
        }
    }
    out->len = (size_t)len;
    return true;
fail:
    cddb_col_destroy(out);
    return false;
}

/* =========================================================================
 * StringDict & DictColumn
 * ========================================================================= */
static bool dict_rehash(cddb_string_dict_t *d, size_t ncap) {
    uint32_t *slots = (uint32_t *)calloc(ncap, sizeof(uint32_t));
    if (!slots) return false;
    size_t mask = ncap - 1u;
    for (size_t id = 0; id < d->len; id++) {
        size_t pos = (size_t)hash_str_fnv(d->values[id]) & mask;
        while (slots[pos] != 0u) pos = (pos + 1u) & mask;
        slots[pos] = (uint32_t)(id + 1u);
    }
    free(d->hash_slots);
    d->hash_slots = slots;
    d->hash_cap = ncap;
    return true;
}

void cddb_string_dict_init(cddb_string_dict_t *d, size_t cap_hint) {
    if (!d) return;
    memset(d, 0, sizeof(*d));
    if (cap_hint > 0u) {
        size_t hc = 16u;
        while (hc < cap_hint * 2u) hc *= 2u;
        (void)dict_rehash(d, hc);
    }
}

void cddb_string_dict_destroy(cddb_string_dict_t *d) {
    if (!d) return;
    for (size_t i = 0; i < d->len; i++) free(d->values[i]);
    free(d->values);
    free(d->hash_slots);
    memset(d, 0, sizeof(*d));
}

bool cddb_string_dict_get_id(const cddb_string_dict_t *d, const char *s, uint32_t *out_id) {
    if (!d || !s || d->hash_cap == 0u) return false;
    size_t mask = d->hash_cap - 1u;
    size_t pos = (size_t)hash_str_fnv(s) & mask;
    for (size_t step = 0; step < d->hash_cap; step++) {
        uint32_t cur = d->hash_slots[pos];
        if (cur == 0u) return false;
        if (strcmp(d->values[cur - 1u], s) == 0) {
            if (out_id) *out_id = cur - 1u;
            return true;
        }
        pos = (pos + 1u) & mask;
    }
    return false;
}

bool cddb_string_dict_intern(cddb_string_dict_t *d, const char *s, uint32_t *out_id) {
    if (!d || !s) return false;
    if (cddb_string_dict_get_id(d, s, out_id)) return true;
    if ((d->len + 1u) * 2u > d->hash_cap) {
        size_t ncap = d->hash_cap ? d->hash_cap * 2u : 16u;
        if (!dict_rehash(d, ncap)) return false;
    }
    if (d->len == d->cap) {
        size_t ncap = d->cap ? d->cap * 2u : 8u;
        char **nv = (char **)realloc(d->values, ncap * sizeof(char *));
        if (!nv) return false;
        d->values = nv;
        d->cap = ncap;
    }
    char *dup = col_strdup(s, strlen(s));
    if (!dup) return false;
    uint32_t id = (uint32_t)d->len;
    d->values[d->len++] = dup;
    size_t mask = d->hash_cap - 1u;
    size_t pos = (size_t)hash_str_fnv(dup) & mask;
    while (d->hash_slots[pos] != 0u) pos = (pos + 1u) & mask;
    d->hash_slots[pos] = id + 1u;
    if (out_id) *out_id = id;
    return true;
}

const char *cddb_string_dict_resolve(const cddb_string_dict_t *d, uint32_t id) {
    return (d && (size_t)id < d->len) ? d->values[id] : NULL;
}

bool cddb_string_dict_encode(const cddb_string_dict_t *d, cddb_buf_t *out) {
    if (!d || !out || d->len > UINT32_MAX) return false;
    if (!cddb_buf_push_u32(out, (uint32_t)d->len)) return false;
    for (size_t i = 0; i < d->len; i++) {
        if (!cddb_buf_push_len_bytes(out, d->values[i], strlen(d->values[i]))) return false;
    }
    return true;
}

bool cddb_string_dict_decode(const uint8_t *buf, size_t buf_len, size_t *pos, cddb_string_dict_t *out) {
    uint32_t cnt = 0u;
    if (!cddb_read_u32(buf, buf_len, pos, &cnt)) return false;
    if ((size_t)cnt > buf_len - *pos) return false;
    cddb_string_dict_init(out, (size_t)cnt);
    for (uint32_t i = 0; i < cnt; i++) {
        const uint8_t *sp = NULL;
        size_t sl = 0u;
        if (!cddb_read_bytes(buf, buf_len, pos, &sp, &sl)) { cddb_string_dict_destroy(out); return false; }
        char *s = col_strdup((const char *)sp, sl);
        if (!s || !cddb_string_dict_intern(out, s, NULL)) {
            free(s); cddb_string_dict_destroy(out); return false;
        }
        free(s);
    }
    return true;
}

void cddb_dict_col_init(cddb_dict_col_t *dc, size_t rows_hint, size_t dict_hint) {
    if (!dc) return;
    cddb_string_dict_init(&dc->dict, dict_hint);
    (void)cddb_col_init_with_capacity(&dc->codes, CDDB_COL_U32, rows_hint);
}

void cddb_dict_col_destroy(cddb_dict_col_t *dc) {
    if (!dc) return;
    cddb_string_dict_destroy(&dc->dict);
    cddb_col_destroy(&dc->codes);
}

bool cddb_dict_col_set(cddb_dict_col_t *dc, size_t row, const char *val) {
    uint32_t id = 0u;
    return dc && cddb_string_dict_intern(&dc->dict, val, &id) && cddb_col_set_u32(&dc->codes, row, id);
}

const char *cddb_dict_col_get(const cddb_dict_col_t *dc, size_t row) {
    if (!dc) return NULL;
    const uint32_t *id = cddb_col_get_u32(&dc->codes, row);
    return id ? cddb_string_dict_resolve(&dc->dict, *id) : NULL;
}

size_t cddb_dict_col_count_eq(const cddb_dict_col_t *dc, const char *val) {
    uint32_t id = 0u;
    if (!dc || !cddb_string_dict_get_id(&dc->dict, val, &id)) return 0u;
    return cddb_col_count_cmp(&dc->codes, DC_CMP_EQ, id);
}

size_t cddb_dict_col_filter_eq(const cddb_dict_col_t *dc, const char *val, uint32_t **out, size_t *cap) {
    uint32_t id = 0u;
    if (!dc || !cddb_string_dict_get_id(&dc->dict, val, &id)) return 0u;
    return cddb_col_filter_cmp(&dc->codes, DC_CMP_EQ, id, out, cap);
}

bool cddb_dict_col_encode(const cddb_dict_col_t *dc, cddb_buf_t *out) {
    return dc && cddb_string_dict_encode(&dc->dict, out) && cddb_col_encode(&dc->codes, out);
}

bool cddb_dict_col_decode(const uint8_t *buf, size_t buf_len, size_t *pos, cddb_dict_col_t *out) {
    memset(out, 0, sizeof(*out));
    if (!cddb_string_dict_decode(buf, buf_len, pos, &out->dict)) return false;
    if (!cddb_col_decode(buf, buf_len, pos, CDDB_COL_U32, &out->codes)) {
        cddb_string_dict_destroy(&out->dict);
        return false;
    }
    return true;
}

/* =========================================================================
 * Sharded CoW Index & Paged Row-to-Entity
 * ========================================================================= */
static cddb_idx_shard_t *shard_alloc(size_t cap) {
    cddb_idx_shard_t *s = (cddb_idx_shard_t *)calloc(1u, sizeof(cddb_idx_shard_t));
    if (!s) return NULL;
    atomic_init(&s->refcnt, 1u);
    if (cap > 0u) {
        s->entries = (cddb_idx_kv_t *)calloc(cap, sizeof(cddb_idx_kv_t));
        s->states = (uint8_t *)calloc(cap, sizeof(uint8_t));
        if (!s->entries || !s->states) { free(s->entries); free(s->states); free(s); return NULL; }
        s->cap = cap;
    }
    return s;
}

static void shard_release(cddb_idx_shard_t *s) {
    if (s && atomic_fetch_sub_explicit(&s->refcnt, 1u, memory_order_acq_rel) == 1u) {
        free(s->entries);
        free(s->states);
        free(s);
    }
}

static cddb_idx_shard_t *shard_clone(const cddb_idx_shard_t *src) {
    cddb_idx_shard_t *dst = shard_alloc(src->cap);
    if (!dst) return NULL;
    dst->len = src->len;
    dst->tombstones = src->tombstones;
    if (src->cap > 0u) {
        memcpy(dst->entries, src->entries, src->cap * sizeof(cddb_idx_kv_t));
        memcpy(dst->states, src->states, src->cap * sizeof(uint8_t));
    }
    return dst;
}

static bool shard_rehash(cddb_idx_shard_t *s, size_t ncap) {
    cddb_idx_kv_t *ne = (cddb_idx_kv_t *)calloc(ncap, sizeof(cddb_idx_kv_t));
    uint8_t *ns = (uint8_t *)calloc(ncap, sizeof(uint8_t));
    if (!ne || !ns) { free(ne); free(ns); return false; }
    size_t mask = ncap - 1u;
    for (size_t i = 0; i < s->cap; i++) {
        if (s->states[i] == 1u) {
            size_t pos = (size_t)((s->entries[i].key * 0x9E3779B97F4A7C15ULL) >> 32) & mask;
            while (ns[pos] == 1u) pos = (pos + 1u) & mask;
            ns[pos] = 1u;
            ne[pos] = s->entries[i];
        }
    }
    free(s->entries);
    free(s->states);
    s->entries = ne;
    s->states = ns;
    s->cap = ncap;
    s->tombstones = 0u;
    return true;
}

void cddb_sharded_idx_init(cddb_sharded_idx_t *idx) {
    if (!idx) return;
    memset(idx, 0, sizeof(*idx));
}

void cddb_sharded_idx_destroy(cddb_sharded_idx_t *idx) {
    if (!idx) return;
    for (size_t i = 0; i < CDDB_DIR_SHARDS; i++) shard_release(idx->shards[i]);
    memset(idx, 0, sizeof(*idx));
}

bool cddb_sharded_idx_clone(cddb_sharded_idx_t *dst, const cddb_sharded_idx_t *src) {
    if (!dst || !src) return false;
    dst->len = src->len;
    for (size_t i = 0; i < CDDB_DIR_SHARDS; i++) {
        dst->shards[i] = src->shards[i];
        if (dst->shards[i]) atomic_fetch_add_explicit(&dst->shards[i]->refcnt, 1u, memory_order_relaxed);
    }
    return true;
}

static ssize_t shard_find(const cddb_idx_shard_t *s, uint64_t key, size_t *first_tomb) {
    if (!s || s->cap == 0u) return -1;
    size_t mask = s->cap - 1u;
    size_t pos = (size_t)((key * 0x9E3779B97F4A7C15ULL) >> 32) & mask;
    size_t tomb = SIZE_MAX;
    for (size_t step = 0; step < s->cap; step++) {
        uint8_t st = s->states[pos];
        if (st == 0u) {
            if (first_tomb) *first_tomb = (tomb != SIZE_MAX) ? tomb : pos;
            return -1;
        }
        if (st == 1u && s->entries[pos].key == key) return (ssize_t)pos;
        if (st == 2u && tomb == SIZE_MAX) tomb = pos;
        pos = (pos + 1u) & mask;
    }
    if (first_tomb) *first_tomb = tomb;
    return -1;
}

bool cddb_sharded_idx_get(const cddb_sharded_idx_t *idx, uint64_t key, uint64_t *a, uint64_t *b) {
    if (!idx) return false;
    const cddb_idx_shard_t *s = idx->shards[shard_idx_u64(key)];
    ssize_t slot = shard_find(s, key, NULL);
    if (slot < 0) return false;
    if (a) *a = s->entries[slot].val_a;
    if (b) *b = s->entries[slot].val_b;
    return true;
}

static cddb_idx_shard_t *idx_shard_mut(cddb_sharded_idx_t *idx, size_t si) {
    cddb_idx_shard_t *s = idx->shards[si];
    if (!s) {
        s = shard_alloc(16u);
        idx->shards[si] = s;
        return s;
    }
    if (atomic_load_explicit(&s->refcnt, memory_order_acquire) > 1u) {
        cddb_idx_shard_t *cl = shard_clone(s);
        if (!cl) return NULL;
        shard_release(s);
        idx->shards[si] = cl;
        s = cl;
    }
    return s;
}

bool cddb_sharded_idx_insert(
    cddb_sharded_idx_t *idx, uint64_t key, uint64_t a, uint64_t b, bool *inserted_new) {
    if (!idx) return false;
    size_t si = shard_idx_u64(key);
    cddb_idx_shard_t *s = idx_shard_mut(idx, si);
    if (!s) return false;
    if ((s->len + s->tombstones + 1u) * 10u >= s->cap * 7u) {
        size_t ncap = s->cap ? ((s->len * 2u >= s->cap) ? s->cap * 2u : s->cap) : 16u;
        if (!shard_rehash(s, ncap)) return false;
    }
    size_t ins = SIZE_MAX;
    ssize_t found = shard_find(s, key, &ins);
    if (found >= 0) {
        s->entries[found].val_a = a;
        s->entries[found].val_b = b;
        if (inserted_new) *inserted_new = false;
        return true;
    }
    if (ins == SIZE_MAX) return false;
    if (s->states[ins] == 2u) s->tombstones--;
    s->states[ins] = 1u;
    s->entries[ins] = (cddb_idx_kv_t){ key, a, b };
    s->len++;
    idx->len++;
    if (inserted_new) *inserted_new = true;
    return true;
}

bool cddb_sharded_idx_remove(cddb_sharded_idx_t *idx, uint64_t key, uint64_t *old_a, uint64_t *old_b) {
    if (!idx) return false;
    size_t si = shard_idx_u64(key);
    const cddb_idx_shard_t *cs = idx->shards[si];
    if (shard_find(cs, key, NULL) < 0) return false;
    cddb_idx_shard_t *s = idx_shard_mut(idx, si);
    if (!s) return false;
    ssize_t slot = shard_find(s, key, NULL);
    if (slot < 0) return false;
    if (old_a) *old_a = s->entries[slot].val_a;
    if (old_b) *old_b = s->entries[slot].val_b;
    s->states[slot] = 2u;
    s->len--;
    s->tombstones++;
    idx->len--;
    return true;
}

static cddb_cow_u64_t *cow_u64_new(size_t cap) {
    cddb_cow_u64_t *v = (cddb_cow_u64_t *)calloc(1u, sizeof(cddb_cow_u64_t));
    if (!v) return NULL;
    atomic_init(&v->refcnt, 1u);
    if (cap > 0u) {
        v->items = (uint64_t *)malloc(cap * sizeof(uint64_t));
        if (!v->items) { free(v); return NULL; }
        v->cap = cap;
    }
    return v;
}

static cddb_cow_u64_t *cow_u64_retain(cddb_cow_u64_t *v) {
    if (v) atomic_fetch_add_explicit(&v->refcnt, 1u, memory_order_relaxed);
    return v;
}

static void cow_u64_release(cddb_cow_u64_t *v) {
    if (v && atomic_fetch_sub_explicit(&v->refcnt, 1u, memory_order_acq_rel) == 1u) {
        free(v->items);
        free(v);
    }
}

static bool cow_u64_ensure_mut(cddb_cow_u64_t **vp) {
    cddb_cow_u64_t *v = *vp;
    if (!v) { *vp = cow_u64_new(0u); return *vp != NULL; }
    if (atomic_load_explicit(&v->refcnt, memory_order_acquire) <= 1u) return true;
    cddb_cow_u64_t *cl = cow_u64_new(v->len);
    if (!cl) return false;
    if (v->len > 0u) memcpy(cl->items, v->items, v->len * sizeof(uint64_t));
    cl->len = v->len;
    cow_u64_release(v);
    *vp = cl;
    return true;
}

static bool cow_u64_set(cddb_cow_u64_t **vp, size_t idx, uint64_t val) {
    if (!vp || !cow_u64_ensure_mut(vp)) return false;
    cddb_cow_u64_t *v = *vp;
    if (idx + 1u > v->cap) {
        size_t ncap = v->cap ? v->cap : 16u;
        while (ncap < idx + 1u) ncap *= 2u;
        uint64_t *ni = (uint64_t *)realloc(v->items, ncap * sizeof(uint64_t));
        if (!ni) return false;
        v->items = ni;
        v->cap = ncap;
    }
    while (v->len <= idx) v->items[v->len++] = UINT64_MAX;
    v->items[idx] = val;
    return true;
}

bool cddb_cow_u64_push(cddb_cow_u64_t **vecp, uint64_t val) {
    return vecp && *vecp && cow_u64_set(vecp, (*vecp)->len, val);
}

static bool cow_u64_pop(cddb_cow_u64_t **vp, size_t *out) {
    if (!vp || !*vp || (*vp)->len == 0u || !cow_u64_ensure_mut(vp)) return false;
    *out = (size_t)(*vp)->items[--(*vp)->len];
    return true;
}

/* =========================================================================
 * TableSnapshot & TableEngine
 * ========================================================================= */
typedef struct {
    atomic_uint_fast32_t refcnt;
    cddb_named_col_t nc;
} named_col_rc_t;

static void col_drop_cb(void *ptr) {
    cddb_col_t *c = (cddb_col_t *)ptr;
    if (c) { cddb_col_destroy(c); free(c); }
}

static named_col_rc_t *named_col_new(const char *name, cddb_col_kind_t kind) {
    named_col_rc_t *rc = (named_col_rc_t *)calloc(1u, sizeof(named_col_rc_t));
    if (!rc) return NULL;
    atomic_init(&rc->refcnt, 1u);
    rc->nc.name = col_strdup(name, strlen(name));
    cddb_col_t *init = (cddb_col_t *)calloc(1u, sizeof(cddb_col_t));
    if (!rc->nc.name || !init) { free(rc->nc.name); free(init); free(rc); return NULL; }
    cddb_col_init(init, kind);
    dc_rcu_cell_init(&rc->nc.rcu, init);
    return rc;
}

static cddb_named_col_t *named_col_retain(cddb_named_col_t *nc) {
    if (nc) {
        named_col_rc_t *rc = (named_col_rc_t *)((uint8_t *)nc - offsetof(named_col_rc_t, nc));
        atomic_fetch_add_explicit(&rc->refcnt, 1u, memory_order_relaxed);
    }
    return nc;
}

static void named_col_release(cddb_named_col_t *nc) {
    if (!nc) return;
    named_col_rc_t *rc = (named_col_rc_t *)((uint8_t *)nc - offsetof(named_col_rc_t, nc));
    if (atomic_fetch_sub_explicit(&rc->refcnt, 1u, memory_order_acq_rel) == 1u) {
        dc_rcu_cell_destroy(&nc->rcu, col_drop_cb);
        free(nc->name);
        free(rc);
    }
}

cddb_table_snap_t *cddb_table_snap_new(void) {
    cddb_table_snap_t *s = (cddb_table_snap_t *)calloc(1u, sizeof(cddb_table_snap_t));
    if (!s) return NULL;
    cddb_sharded_idx_init(&s->entity_to_row);
    s->row_to_entity = cow_u64_new(0u);
    s->free_rows = cow_u64_new(0u);
    if (!s->row_to_entity || !s->free_rows) { cddb_table_snap_destroy(s); return NULL; }
    return s;
}

void cddb_table_snap_destroy(cddb_table_snap_t *s) {
    if (!s) return;
    cddb_sharded_idx_destroy(&s->entity_to_row);
    cow_u64_release(s->row_to_entity);
    cow_u64_release(s->free_rows);
    for (int k = 0; k < 3; k++) {
        for (size_t i = 0; i < s->num_cols[k]; i++) named_col_release(s->cols[k][i]);
        free(s->cols[k]);
    }
    free(s);
}

static cddb_named_col_t **snap_family_list(
    cddb_table_snap_t *snap, cddb_col_kind_t kind, cddb_named_col_t ****out_arr, size_t **out_n) {
    int k = (int)kind;
    *out_arr = &snap->cols[k];
    *out_n = &snap->num_cols[k];
    return **out_arr;
}

bool cddb_table_snap_attach_col(cddb_table_snap_t *snap, const char *name, cddb_col_t col) {
    if (!snap || !name) { cddb_col_destroy(&col); return false; }
    cddb_named_col_t ***arrp = NULL;
    size_t *np = NULL;
    snap_family_list(snap, col.kind, &arrp, &np);
    named_col_rc_t *rc = (named_col_rc_t *)calloc(1u, sizeof(named_col_rc_t));
    cddb_col_t *hc = (cddb_col_t *)malloc(sizeof(cddb_col_t));
    if (!rc || !hc) { free(rc); free(hc); cddb_col_destroy(&col); return false; }
    atomic_init(&rc->refcnt, 1u);
    rc->nc.name = col_strdup(name, strlen(name));
    if (!rc->nc.name) { free(rc); free(hc); cddb_col_destroy(&col); return false; }
    *hc = col;
    dc_rcu_cell_init(&rc->nc.rcu, hc);
    cddb_named_col_t **narr = (cddb_named_col_t **)realloc(*arrp, (*np + 1u) * sizeof(cddb_named_col_t *));
    if (!narr) { named_col_release(&rc->nc); return false; }
    *arrp = narr;
    (*arrp)[(*np)++] = &rc->nc;
    return true;
}

static void snap_drop_cb(void *ptr) { cddb_table_snap_destroy((cddb_table_snap_t *)ptr); }

static cddb_table_snap_t *snap_clone(const cddb_table_snap_t *src) {
    cddb_table_snap_t *dst = (cddb_table_snap_t *)calloc(1u, sizeof(cddb_table_snap_t));
    if (!dst) return NULL;
    if (!cddb_sharded_idx_clone(&dst->entity_to_row, &src->entity_to_row)) {
        cddb_table_snap_destroy(dst);
        return NULL;
    }
    dst->row_to_entity = cow_u64_retain(src->row_to_entity);
    dst->free_rows = cow_u64_retain(src->free_rows);
    for (int k = 0; k < 3; k++) {
        if (src->num_cols[k] > 0u) {
            dst->cols[k] = (cddb_named_col_t **)calloc(src->num_cols[k], sizeof(cddb_named_col_t *));
            if (!dst->cols[k]) { cddb_table_snap_destroy(dst); return NULL; }
            dst->num_cols[k] = src->num_cols[k];
            for (size_t i = 0; i < src->num_cols[k]; i++) dst->cols[k][i] = named_col_retain(src->cols[k][i]);
        }
    }
    return dst;
}

static ssize_t find_named_col(cddb_named_col_t *const *cols, size_t n, const char *name) {
    for (size_t i = 0; i < n; i++) {
        if (strcmp(cols[i]->name, name) == 0) return (ssize_t)i;
    }
    return -1;
}

const cddb_col_t *cddb_snap_find_col(
    const cddb_table_snap_t *snap, cddb_col_kind_t kind, const char *name, const dc_qsbr_guard_t *g) {
    if (!snap || !name || !g) return NULL;
    int k = (int)kind;
    ssize_t idx = find_named_col(snap->cols[k], snap->num_cols[k], name);
    return (idx >= 0) ? (const cddb_col_t *)dc_rcu_cell_load(&snap->cols[k][idx]->rcu, g) : NULL;
}

typedef struct {
    char *name;
    cddb_col_t col;
} staged_col_t;

typedef struct {
    staged_col_t *items;
    size_t len;
    size_t cap;
} staged_family_t;

static void staged_family_destroy(staged_family_t *sf) {
    for (size_t i = 0; i < sf->len; i++) { free(sf->items[i].name); cddb_col_destroy(&sf->items[i].col); }
    free(sf->items);
    sf->items = NULL; sf->len = 0u; sf->cap = 0u;
}

static cddb_col_t *staged_get_or_clone(
    cddb_table_snap_t *snap, staged_family_t *sf, cddb_col_kind_t kind,
    const char *name, const dc_qsbr_guard_t *g, bool *schema_changed) {
    for (size_t i = 0; i < sf->len; i++) {
        if (strcmp(sf->items[i].name, name) == 0) return &sf->items[i].col;
    }
    cddb_named_col_t ***arrp = NULL;
    size_t *np = NULL;
    snap_family_list(snap, kind, &arrp, &np);
    ssize_t idx = find_named_col(*arrp, *np, name);
    cddb_col_t cloned;
    if (idx >= 0) {
        const cddb_col_t *cur = (const cddb_col_t *)dc_rcu_cell_load(&(*arrp)[idx]->rcu, g);
        if (!cddb_col_clone(&cloned, cur)) return NULL;
    } else {
        named_col_rc_t *rc = named_col_new(name, kind);
        if (!rc) return NULL;
        cddb_named_col_t **narr = (cddb_named_col_t **)realloc(*arrp, (*np + 1u) * sizeof(cddb_named_col_t *));
        if (!narr) { named_col_release(&rc->nc); return NULL; }
        *arrp = narr;
        (*arrp)[(*np)++] = &rc->nc;
        *schema_changed = true;
        cddb_col_init(&cloned, kind);
    }
    if (sf->len == sf->cap) {
        size_t ncap = sf->cap ? sf->cap * 2u : 4u;
        staged_col_t *ni = (staged_col_t *)realloc(sf->items, ncap * sizeof(staged_col_t));
        if (!ni) { cddb_col_destroy(&cloned); return NULL; }
        sf->items = ni;
        sf->cap = ncap;
    }
    sf->items[sf->len].name = col_strdup(name, strlen(name));
    if (!sf->items[sf->len].name) { cddb_col_destroy(&cloned); return NULL; }
    sf->items[sf->len].col = cloned;
    return &sf->items[sf->len++].col;
}

static bool clear_row_in_family(
    cddb_table_snap_t *snap, staged_family_t *sf, cddb_col_kind_t kind,
    size_t row, const dc_qsbr_guard_t *g) {
    cddb_named_col_t ***arrp = NULL;
    size_t *np = NULL;
    snap_family_list(snap, kind, &arrp, &np);
    for (size_t i = 0; i < *np; i++) {
        const char *name = (*arrp)[i]->name;
        cddb_col_t *found = NULL;
        for (size_t j = 0; j < sf->len; j++) {
            if (strcmp(sf->items[j].name, name) == 0) { found = &sf->items[j].col; break; }
        }
        if (found) {
            if (!cddb_col_clear_slot(found, row)) return false;
        } else {
            const cddb_col_t *cur = (const cddb_col_t *)dc_rcu_cell_load(&(*arrp)[i]->rcu, g);
            if (cddb_col_is_valid(cur, row)) {
                bool dummy = false;
                cddb_col_t *c = staged_get_or_clone(snap, sf, kind, name, g, &dummy);
                if (!c || !cddb_col_clear_slot(c, row)) return false;
            }
        }
    }
    return true;
}

static void publish_staged_family(
    cddb_table_snap_t *snap, staged_family_t *sf, cddb_col_kind_t kind, dc_qsbr_collector_t *col) {
    cddb_named_col_t ***arrp = NULL;
    size_t *np = NULL;
    snap_family_list(snap, kind, &arrp, &np);
    for (size_t i = 0; i < sf->len; i++) {
        ssize_t idx = find_named_col(*arrp, *np, sf->items[i].name);
        if (idx >= 0) {
            cddb_col_t *heap_col = (cddb_col_t *)malloc(sizeof(cddb_col_t));
            if (heap_col) {
                *heap_col = sf->items[i].col;
                sf->items[i].col.pages = NULL;
                sf->items[i].col.num_pages = 0u;
                (void)dc_rcu_cell_swap(&(*arrp)[idx]->rcu, heap_col, col, col_drop_cb);
            }
        }
    }
}

bool cddb_table_init(cddb_table_t *t, size_t max_threads) {
    if (!t) return false;
    memset(t, 0, sizeof(*t));
    if (!dc_qsbr_collector_init(&t->collector, max_threads ? max_threads : CDDB_MAX_THREADS)) return false;
    cddb_table_snap_t *s_pub = cddb_table_snap_new();
    cddb_table_snap_t *s_wr = cddb_table_snap_new();
    if (!s_pub || !s_wr) {
        cddb_table_snap_destroy(s_pub); cddb_table_snap_destroy(s_wr);
        dc_qsbr_collector_destroy(&t->collector);
        return false;
    }
    dc_rcu_cell_init(&t->snapshot, s_pub);
    dc_spin_mutex_init(&t->writer_lock);
    t->writer_snap = s_wr;
    return true;
}

void cddb_table_destroy(cddb_table_t *t) {
    if (!t) return;
    dc_rcu_cell_destroy(&t->snapshot, snap_drop_cb);
    cddb_table_snap_destroy(t->writer_snap);
    t->writer_snap = NULL;
    dc_qsbr_collector_destroy(&t->collector);
}

static bool apply_entity_insert(
    cddb_table_snap_t *snap, const cddb_entity_t *e,
    staged_family_t *isf, staged_family_t *ssf, staged_family_t *bsf,
    const dc_qsbr_guard_t *g, bool *dir_changed, bool *schema_changed) {
    uint64_t existing = 0ULL;
    size_t row = 0u;
    if (cddb_sharded_idx_get(&snap->entity_to_row, e->entity_id, &existing, NULL)) {
        row = (size_t)existing;
        if (!clear_row_in_family(snap, isf, CDDB_COL_U32, row, g) ||
            !clear_row_in_family(snap, ssf, CDDB_COL_STR, row, g) ||
            !clear_row_in_family(snap, bsf, CDDB_COL_BLOB, row, g)) return false;
    } else {
        if (cow_u64_pop(&snap->free_rows, &row)) {
            if (!cow_u64_set(&snap->row_to_entity, row, e->entity_id)) return false;
        } else {
            row = snap->row_to_entity->len;
            if (!cddb_cow_u64_push(&snap->row_to_entity, e->entity_id)) return false;
        }
        bool ins_new = false;
        if (!cddb_sharded_idx_insert(&snap->entity_to_row, e->entity_id, (uint64_t)row, 0ULL, &ins_new)) return false;
        *dir_changed = true;
    }
    for (size_t i = 0; i < e->fam[1].len; i++) {
        cddb_col_t *c = staged_get_or_clone(snap, isf, CDDB_COL_U32, e->fam[1].items[i].key, g, schema_changed);
        if (!c || !cddb_col_set_u32(c, row, e->fam[1].items[i].u32_val)) return false;
    }
    for (size_t i = 0; i < e->fam[0].len; i++) {
        cddb_col_t *c = staged_get_or_clone(snap, ssf, CDDB_COL_STR, e->fam[0].items[i].key, g, schema_changed);
        if (!c || !cddb_col_set_str(c, row, e->fam[0].items[i].str_val)) return false;
    }
    for (size_t i = 0; i < e->fam[2].len; i++) {
        cddb_col_t *c = staged_get_or_clone(snap, bsf, CDDB_COL_BLOB, e->fam[2].items[i].key, g, schema_changed);
        if (!c || !cddb_col_set_blob(c, row, e->fam[2].items[i].blob_val, e->fam[2].items[i].blob_len)) return false;
    }
    return true;
}

bool cddb_table_apply_batch(cddb_table_t *t, const cddb_write_cmd_t *cmds, size_t count) {
    if (!t) return false;
    if (count == 0u) return true;
    dc_spin_mutex_lock(&t->writer_lock);
    staged_family_t isf = {0}, ssf = {0}, bsf = {0};
    bool dir_changed = false, schema_changed = false, ok = true;

    dc_qsbr_participant_t part;
    if (!dc_qsbr_register(&t->collector.domain, &part)) {
        dc_spin_mutex_unlock(&t->writer_lock);
        return false;
    }
    dc_qsbr_guard_t g = dc_qsbr_pin(&part);
    for (size_t i = 0; i < count && ok; i++) {
        const cddb_write_cmd_t *cmd = &cmds[i];
        if (cmd->kind == CDDB_CMD_INSERT) {
            ok = apply_entity_insert(t->writer_snap, &cmd->entity, &isf, &ssf, &bsf, &g, &dir_changed, &schema_changed);
        } else if (cmd->kind == CDDB_CMD_BATCH_INSERT) {
            for (size_t j = 0; j < cmd->batch_len && ok; j++) {
                ok = apply_entity_insert(t->writer_snap, &cmd->batch[j], &isf, &ssf, &bsf, &g, &dir_changed, &schema_changed);
            }
        } else if (cmd->kind == CDDB_CMD_DELETE) {
            uint64_t r64 = 0ULL;
            if (cddb_sharded_idx_remove(&t->writer_snap->entity_to_row, cmd->entity_id, &r64, NULL)) {
                size_t row = (size_t)r64;
                if (row < t->writer_snap->row_to_entity->len) {
                    (void)cow_u64_set(&t->writer_snap->row_to_entity, row, UINT64_MAX);
                }
                (void)cddb_cow_u64_push(&t->writer_snap->free_rows, (uint64_t)row);
                dir_changed = true;
                ok = clear_row_in_family(t->writer_snap, &isf, CDDB_COL_U32, row, &g) &&
                     clear_row_in_family(t->writer_snap, &ssf, CDDB_COL_STR, row, &g) &&
                     clear_row_in_family(t->writer_snap, &bsf, CDDB_COL_BLOB, row, &g);
            }
        }
    }
    dc_qsbr_unpin(&g);
    dc_qsbr_unregister(&part);

    if (ok) {
        publish_staged_family(t->writer_snap, &isf, CDDB_COL_U32, &t->collector);
        publish_staged_family(t->writer_snap, &ssf, CDDB_COL_STR, &t->collector);
        publish_staged_family(t->writer_snap, &bsf, CDDB_COL_BLOB, &t->collector);
        if (dir_changed || schema_changed) {
            cddb_table_snap_t *pub = snap_clone(t->writer_snap);
            if (pub) (void)dc_rcu_cell_swap(&t->snapshot, pub, &t->collector, snap_drop_cb);
            else ok = false;
        }
    }
    staged_family_destroy(&isf);
    staged_family_destroy(&ssf);
    staged_family_destroy(&bsf);
    dc_spin_mutex_unlock(&t->writer_lock);
    (void)dc_qsbr_collector_collect(&t->collector);
    return ok;
}

bool cddb_table_evict_from_memory(cddb_table_t *t, uint64_t entity_id, bool *was_present) {
    if (was_present) *was_present = false;
    if (!t) return false;
    dc_spin_mutex_lock(&t->writer_lock);
    uint64_t r64 = 0ULL;
    if (!cddb_sharded_idx_remove(&t->writer_snap->entity_to_row, entity_id, &r64, NULL)) {
        dc_spin_mutex_unlock(&t->writer_lock);
        return true;
    }
    if (was_present) *was_present = true;
    size_t row = (size_t)r64;
    if (row < t->writer_snap->row_to_entity->len) (void)cow_u64_set(&t->writer_snap->row_to_entity, row, UINT64_MAX);
    (void)cddb_cow_u64_push(&t->writer_snap->free_rows, (uint64_t)row);

    staged_family_t isf = {0}, ssf = {0}, bsf = {0};
    dc_qsbr_participant_t part;
    bool ok = dc_qsbr_register(&t->collector.domain, &part);
    if (ok) {
        dc_qsbr_guard_t g = dc_qsbr_pin(&part);
        ok = clear_row_in_family(t->writer_snap, &isf, CDDB_COL_U32, row, &g) &&
             clear_row_in_family(t->writer_snap, &ssf, CDDB_COL_STR, row, &g) &&
             clear_row_in_family(t->writer_snap, &bsf, CDDB_COL_BLOB, row, &g);
        dc_qsbr_unpin(&g);
        dc_qsbr_unregister(&part);
    }
    if (ok) {
        publish_staged_family(t->writer_snap, &isf, CDDB_COL_U32, &t->collector);
        publish_staged_family(t->writer_snap, &ssf, CDDB_COL_STR, &t->collector);
        publish_staged_family(t->writer_snap, &bsf, CDDB_COL_BLOB, &t->collector);
        cddb_table_snap_t *pub = snap_clone(t->writer_snap);
        if (pub) (void)dc_rcu_cell_swap(&t->snapshot, pub, &t->collector, snap_drop_cb);
        else ok = false;
    }
    staged_family_destroy(&isf);
    staged_family_destroy(&ssf);
    staged_family_destroy(&bsf);
    dc_spin_mutex_unlock(&t->writer_lock);
    (void)dc_qsbr_collector_collect(&t->collector);
    return ok;
}

bool cddb_table_snapshot_entity_guarded(
    const cddb_table_t *t, uint64_t entity_id, const dc_qsbr_guard_t *g, cddb_entity_t *out) {
    if (!t || !g || !out) return false;
    const cddb_table_snap_t *snap = cddb_table_load_snap(t, g);
    uint64_t r64 = 0ULL;
    if (!snap || !cddb_sharded_idx_get(&snap->entity_to_row, entity_id, &r64, NULL)) return false;
    size_t row = (size_t)r64;
    cddb_entity_init(out, entity_id);
    for (size_t i = 0; i < snap->num_cols[0]; i++) {
        const cddb_col_t *c = (const cddb_col_t *)dc_rcu_cell_load(&snap->cols[0][i]->rcu, g);
        const uint32_t *v = cddb_col_get_u32(c, row);
        if (v && !cddb_entity_set_int(out, snap->cols[0][i]->name, *v)) goto fail;
    }
    for (size_t i = 0; i < snap->num_cols[1]; i++) {
        const cddb_col_t *c = (const cddb_col_t *)dc_rcu_cell_load(&snap->cols[1][i]->rcu, g);
        const char *v = cddb_col_get_str(c, row);
        if (v && !cddb_entity_set_str(out, snap->cols[1][i]->name, v)) goto fail;
    }
    for (size_t i = 0; i < snap->num_cols[2]; i++) {
        const cddb_col_t *c = (const cddb_col_t *)dc_rcu_cell_load(&snap->cols[2][i]->rcu, g);
        const cddb_blob_t *v = cddb_col_get_blob(c, row);
        if (v && !cddb_entity_set_blob(out, snap->cols[2][i]->name, v->ptr, v->len)) goto fail;
    }
    return true;
fail:
    cddb_entity_destroy(out);
    return false;
}

bool cddb_table_snapshot_entity(cddb_table_t *t, uint64_t entity_id, cddb_entity_t *out) {
    if (!t) return false;
    dc_qsbr_participant_t part;
    if (!dc_qsbr_register(&t->collector.domain, &part)) return false;
    dc_qsbr_guard_t g = dc_qsbr_pin(&part);
    bool ok = cddb_table_snapshot_entity_guarded(t, entity_id, &g, out);
    dc_qsbr_unpin(&g);
    dc_qsbr_unregister(&part);
    return ok;
}

bool cddb_table_replace_snapshot(cddb_table_t *t, cddb_table_snap_t *next_snap) {
    if (!t || !next_snap) return false;
    cddb_table_snap_t *wr = snap_clone(next_snap);
    if (!wr) return false;
    dc_spin_mutex_lock(&t->writer_lock);
    cddb_table_snap_destroy(t->writer_snap);
    t->writer_snap = wr;
    (void)dc_rcu_cell_swap(&t->snapshot, next_snap, &t->collector, snap_drop_cb);
    dc_spin_mutex_unlock(&t->writer_lock);
    (void)dc_qsbr_collector_collect(&t->collector);
    return true;
}

size_t cddb_table_reclaim(cddb_table_t *t) {
    return t ? dc_qsbr_collector_collect(&t->collector) : 0u;
}

size_t cddb_table_live_entities(cddb_table_t *t) {
    if (!t) return 0u;
    dc_qsbr_participant_t part;
    if (!dc_qsbr_register(&t->collector.domain, &part)) return 0u;
    dc_qsbr_guard_t g = dc_qsbr_pin(&part);
    const cddb_table_snap_t *s = cddb_table_load_snap(t, &g);
    size_t n = s ? s->entity_to_row.len : 0u;
    dc_qsbr_unpin(&g);
    dc_qsbr_unregister(&part);
    return n;
}
