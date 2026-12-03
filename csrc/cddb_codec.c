#define _POSIX_C_SOURCE 200809L
#include "cddb.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/types.h>

static uint32_t g_crc_tab[8][256];
static pthread_once_t g_crc_once = PTHREAD_ONCE_INIT;

static void init_crc(void) {
    for (uint32_t i = 0; i < 256u; i++) {
        uint32_t c = i;
        for (int b = 0; b < 8; b++) c = (c & 1u) ? ((c >> 1) ^ 0xEDB88320u) : (c >> 1);
        g_crc_tab[0][i] = c;
    }
    for (int k = 1; k < 8; k++)
        for (int j = 0; j < 256; j++)
            g_crc_tab[k][j] = (g_crc_tab[k - 1][j] >> 8) ^ g_crc_tab[0][g_crc_tab[k - 1][j] & 0xFFu];
}

uint32_t cddb_crc32_ieee(const void *data, size_t len) {
    pthread_once(&g_crc_once, init_crc);
    const uint8_t *p = (const uint8_t *)data;
    if (!p || !len) return 0u;
    uint32_t crc = 0xFFFFFFFFu;
    size_t i = 0;
    for (; i + 8u <= len; i += 8u) {
        uint32_t lo = ((uint32_t)p[i] | ((uint32_t)p[i + 1] << 8) | ((uint32_t)p[i + 2] << 16) | ((uint32_t)p[i + 3] << 24)) ^ crc;
        uint32_t hi = (uint32_t)p[i + 4] | ((uint32_t)p[i + 5] << 8) | ((uint32_t)p[i + 6] << 16) | ((uint32_t)p[i + 7] << 24);
        crc = g_crc_tab[7][lo & 0xFFu] ^ g_crc_tab[6][(lo >> 8) & 0xFFu] ^ g_crc_tab[5][(lo >> 16) & 0xFFu] ^
              g_crc_tab[4][(lo >> 24) & 0xFFu] ^ g_crc_tab[3][hi & 0xFFu] ^ g_crc_tab[2][(hi >> 8) & 0xFFu] ^
              g_crc_tab[1][(hi >> 16) & 0xFFu] ^ g_crc_tab[0][(hi >> 24) & 0xFFu];
    }
    for (; i < len; i++) crc = g_crc_tab[0][(crc ^ p[i]) & 0xFFu] ^ (crc >> 8);
    return ~crc;
}

bool cddb_grow(void **arr, size_t *cap, size_t len, size_t esz) {
    if (len < *cap) return true;
    size_t ncap = *cap ? (*cap * 2u) : 8u;
    while (ncap <= len) ncap *= 2u;
    if (ncap > SIZE_MAX / esz) return false;
    void *nb = realloc(*arr, ncap * esz);
    if (!nb) return false;
    memset((uint8_t *)nb + (*cap) * esz, 0, (ncap - *cap) * esz);
    *arr = nb;
    *cap = ncap;
    return true;
}

char *cddb_strdup_n(const char *s, size_t n) {
    char *o = (char *)malloc(n + 1u);
    if (!o) return NULL;
    if (n && s) memcpy(o, s, n);
    o[n] = '\0';
    return o;
}

char *cddb_join_path(const char *dir, const char *leaf) {
    size_t dl = strlen(dir), ll = strlen(leaf);
    while (dl > 0u && dir[dl - 1u] == '/') dl--;
    char *o = (char *)malloc(dl + ll + 2u);
    if (!o) return NULL;
    if (dl) memcpy(o, dir, dl);
    o[dl] = '/';
    memcpy(o + dl + 1u, leaf, ll + 1u);
    return o;
}

void cddb_buf_destroy(cddb_buf_t *b) { if (b) { free(b->data); memset(b, 0, sizeof(*b)); } }

bool cddb_buf_reserve(cddb_buf_t *b, size_t extra) {
    if (!b || extra > SIZE_MAX - b->len) return false;
    size_t need = b->len + extra;
    if (need <= b->cap) return true;
    size_t ncap = b->cap ? b->cap : 64u;
    while (ncap < need) ncap = (ncap > SIZE_MAX / 2u) ? need : ncap * 2u;
    uint8_t *nb = (uint8_t *)realloc(b->data, ncap);
    if (!nb) return false;
    b->data = nb; b->cap = ncap;
    return true;
}

bool cddb_buf_push_bytes(cddb_buf_t *b, const void *p, size_t n) {
    if (!b) return false;
    if (!n) return true;
    if (!p || !cddb_buf_reserve(b, n)) return false;
    memcpy(b->data + b->len, p, n);
    b->len += n;
    return true;
}

bool cddb_buf_push_le(cddb_buf_t *b, uint64_t v, size_t nb) {
    uint8_t le[8];
    for (size_t i = 0; i < nb; i++) le[i] = (uint8_t)((v >> (i * 8u)) & 0xFFu);
    return cddb_buf_push_bytes(b, le, nb);
}

bool cddb_buf_push_len_bytes(cddb_buf_t *b, const void *p, size_t n) {
    return n <= UINT32_MAX && cddb_buf_push_u32(b, (uint32_t)n) && cddb_buf_push_bytes(b, p, n);
}

bool cddb_read_le(const uint8_t *buf, size_t len, size_t *pos, size_t nb, uint64_t *out) {
    if (!buf || !pos || !out || *pos > len || len - *pos < nb) return false;
    uint64_t v = 0ULL;
    for (size_t i = 0; i < nb; i++) v |= ((uint64_t)buf[*pos + i]) << (i * 8u);
    *out = v; *pos += nb;
    return true;
}

bool cddb_read_bytes(const uint8_t *buf, size_t len, size_t *pos, const uint8_t **out_p, size_t *out_l) {
    uint32_t n = 0u;
    if (!cddb_read_u32(buf, len, pos, &n) || (size_t)n > len - *pos) return false;
    if (out_p) *out_p = buf + *pos;
    if (out_l) *out_l = (size_t)n;
    *pos += (size_t)n;
    return true;
}

bool cddb_encode_frame(const void *payload, size_t len, cddb_buf_t *out) {
    if (!out || len > UINT32_MAX) return false;
    return cddb_buf_reserve(out, CDDB_FRAME_HEADER_LEN + len) &&
           cddb_buf_push_bytes(out, "CDDB", 4u) && cddb_buf_push_u32(out, (uint32_t)len) &&
           cddb_buf_push_u32(out, cddb_crc32_ieee(payload, len)) && cddb_buf_push_bytes(out, payload, len);
}

size_t cddb_decode_frames(const uint8_t *bytes, size_t len, cddb_slice_t **out_frames, size_t *out_valid_end) {
    if (out_frames) *out_frames = NULL;
    if (out_valid_end) *out_valid_end = 0u;
    if (!bytes && len) return 0u;
    size_t pos = 0u, cnt = 0u, cap = 0u;
    cddb_slice_t *arr = NULL;
    while (pos <= len && len - pos >= CDDB_FRAME_HEADER_LEN && memcmp(bytes + pos, "CDDB", 4u) == 0) {
        size_t p = pos + 4u;
        uint32_t plen = 0u, ecrc = 0u;
        if (!cddb_read_u32(bytes, len, &p, &plen) || !cddb_read_u32(bytes, len, &p, &ecrc)) break;
        if ((size_t)plen > len - p || cddb_crc32_ieee(bytes + p, plen) != ecrc) break;
        if (out_frames) {
            if (!cddb_grow((void **)&arr, &cap, cnt, sizeof(cddb_slice_t))) { free(arr); return 0u; }
            arr[cnt] = (cddb_slice_t){ bytes + p, plen };
        }
        cnt++; pos = p + plen;
    }
    if (out_frames) *out_frames = arr;
    if (out_valid_end) *out_valid_end = pos;
    return cnt;
}

static void attr_destroy(cddb_attr_map_t *m, int f) {
    for (size_t i = 0; i < m->len; i++) {
        free(m->items[i].key);
        if (f == 0) free(m->items[i].str_val);
        else if (f == 2) free(m->items[i].blob_val);
    }
    free(m->items); memset(m, 0, sizeof(*m));
}

static cddb_kv_pair_t *attr_upsert(cddb_attr_map_t *m, const char *key, bool *is_new) {
    for (size_t i = 0; i < m->len; i++) if (strcmp(m->items[i].key, key) == 0) { *is_new = false; return &m->items[i]; }
    if (!cddb_grow((void **)&m->items, &m->cap, m->len, sizeof(cddb_kv_pair_t))) return NULL;
    cddb_kv_pair_t *s = &m->items[m->len];
    if (!(s->key = cddb_strdup_n(key, strlen(key)))) return NULL;
    m->len++; *is_new = true;
    return s;
}

static bool attr_clone(cddb_attr_map_t *d, const cddb_attr_map_t *s, int f) {
    memset(d, 0, sizeof(*d));
    if (!s->len) return true;
    d->items = (cddb_kv_pair_t *)calloc(s->len, sizeof(cddb_kv_pair_t));
    if (!d->items) return false;
    d->cap = s->len;
    for (size_t i = 0; i < s->len; i++) {
        d->items[i].key = cddb_strdup_n(s->items[i].key, strlen(s->items[i].key));
        if (!d->items[i].key) { attr_destroy(d, f); return false; }
        if (f == 1) d->items[i].u32_val = s->items[i].u32_val;
        else if (f == 0) {
            if (!(d->items[i].str_val = cddb_strdup_n(s->items[i].str_val, strlen(s->items[i].str_val)))) {
                d->len = i + 1u; attr_destroy(d, f); return false;
            }
        } else if (s->items[i].blob_len) {
            d->items[i].blob_val = (uint8_t *)malloc(s->items[i].blob_len);
            if (!d->items[i].blob_val) { d->len = i + 1u; attr_destroy(d, f); return false; }
            memcpy(d->items[i].blob_val, s->items[i].blob_val, s->items[i].blob_len);
            d->items[i].blob_len = s->items[i].blob_len;
        }
        d->len++;
    }
    return true;
}

void cddb_entity_init(cddb_entity_t *e, uint64_t eid) { if (e) { memset(e, 0, sizeof(*e)); e->entity_id = eid; } }
void cddb_entity_destroy(cddb_entity_t *e) {
    if (!e) return;
    for (int f = 0; f < 3; f++) attr_destroy(&e->fam[f], f);
    e->entity_id = 0u;
}
bool cddb_entity_clone(cddb_entity_t *dst, const cddb_entity_t *src) {
    if (!dst || !src) return false;
    cddb_entity_init(dst, src->entity_id);
    for (int f = 0; f < 3; f++) if (!attr_clone(&dst->fam[f], &src->fam[f], f)) { cddb_entity_destroy(dst); return false; }
    return true;
}

bool cddb_entity_set_int(cddb_entity_t *e, const char *k, uint32_t v) {
    bool nw = false; cddb_kv_pair_t *s = (e && k) ? attr_upsert(&e->fam[1], k, &nw) : NULL;
    if (!s) return false;
    s->u32_val = v;
    return true;
}
bool cddb_entity_set_str(cddb_entity_t *e, const char *k, const char *v) {
    if (!e || !k || !v) return false;
    char *dup = cddb_strdup_n(v, strlen(v)); bool nw = false;
    cddb_kv_pair_t *s = dup ? attr_upsert(&e->fam[0], k, &nw) : NULL;
    if (!s) { free(dup); return false; }
    if (!nw) free(s->str_val);
    s->str_val = dup;
    return true;
}
bool cddb_entity_set_blob(cddb_entity_t *e, const char *k, const uint8_t *v, size_t len) {
    if (!e || !k || (!v && len)) return false;
    uint8_t *dup = len ? (uint8_t *)malloc(len) : NULL;
    if (len && !dup) return false;
    if (len) memcpy(dup, v, len);
    bool nw = false; cddb_kv_pair_t *s = attr_upsert(&e->fam[2], k, &nw);
    if (!s) { free(dup); return false; }
    if (!nw) free(s->blob_val);
    s->blob_val = dup;
    s->blob_len = len;
    return true;
}

const uint32_t *cddb_entity_get_int(const cddb_entity_t *e, const char *k) {
    if (!e || !k) return NULL;
    for (size_t i = 0; i < e->fam[1].len; i++) if (strcmp(e->fam[1].items[i].key, k) == 0) return &e->fam[1].items[i].u32_val;
    return NULL;
}
const char *cddb_entity_get_str(const cddb_entity_t *e, const char *k) {
    if (!e || !k) return NULL;
    for (size_t i = 0; i < e->fam[0].len; i++) if (strcmp(e->fam[0].items[i].key, k) == 0) return e->fam[0].items[i].str_val;
    return NULL;
}

bool cddb_entity_encode(const cddb_entity_t *e, cddb_buf_t *out) {
    if (!e || !out || !cddb_buf_push_u64(out, e->entity_id)) return false;
    for (int f = 0; f < 3; f++) {
        const cddb_attr_map_t *m = &e->fam[f];
        if (m->len > UINT32_MAX || !cddb_buf_push_u32(out, (uint32_t)m->len)) return false;
        for (size_t i = 0; i < m->len; i++) {
            const cddb_kv_pair_t *kv = &m->items[i];
            if (!cddb_buf_push_len_bytes(out, kv->key, strlen(kv->key))) return false;
            bool ok = (f == 1) ? cddb_buf_push_u32(out, kv->u32_val)
                    : (f == 0) ? cddb_buf_push_len_bytes(out, kv->str_val, strlen(kv->str_val))
                               : cddb_buf_push_len_bytes(out, kv->blob_val, kv->blob_len);
            if (!ok) return false;
        }
    }
    return true;
}

bool cddb_entity_decode_from(const uint8_t *buf, size_t len, size_t *pos, cddb_entity_t *out) {
    if (!buf || !pos || !out) return false;
    cddb_entity_init(out, 0u);
    if (!cddb_read_u64(buf, len, pos, &out->entity_id)) return false;
    for (int f = 0; f < 3; f++) {
        uint32_t cnt = 0u;
        if (!cddb_read_u32(buf, len, pos, &cnt) || (size_t)cnt > len - *pos) goto fail;
        for (uint32_t i = 0; i < cnt; i++) {
            const uint8_t *kp = NULL, *vp = NULL; size_t kl = 0u, vl = 0u;
            if (!cddb_read_bytes(buf, len, pos, &kp, &kl)) goto fail;
            char *k = cddb_strdup_n((const char *)kp, kl);
            bool nw = false; cddb_kv_pair_t *slot = k ? attr_upsert(&out->fam[f], k, &nw) : NULL;
            free(k);
            if (!slot) goto fail;
            if (f == 1) { if (!cddb_read_u32(buf, len, pos, &slot->u32_val)) goto fail; }
            else if (f == 0) {
                if (!cddb_read_bytes(buf, len, pos, &vp, &vl)) goto fail;
                char *s = cddb_strdup_n((const char *)vp, vl);
                if (!s) goto fail;
                if (!nw) free(slot->str_val);
                slot->str_val = s;
            } else {
                if (!cddb_read_bytes(buf, len, pos, &vp, &vl)) goto fail;
                uint8_t *b = vl ? (uint8_t *)malloc(vl) : NULL;
                if (vl && !b) goto fail;
                if (vl) memcpy(b, vp, vl);
                if (!nw) free(slot->blob_val);
                slot->blob_val = b;
                slot->blob_len = vl;
            }
        }
    }
    return true;
fail:
    cddb_entity_destroy(out);
    return false;
}

cddb_entity_arc_t *cddb_entity_arc_new(const cddb_entity_t *src) {
    cddb_entity_arc_t *a = src ? (cddb_entity_arc_t *)calloc(1u, sizeof(cddb_entity_arc_t)) : NULL;
    if (!a || !cddb_entity_clone(&a->entity, src)) { free(a); return NULL; }
    atomic_init(&a->refcnt, 1u);
    return a;
}
cddb_entity_arc_t *cddb_entity_arc_retain(cddb_entity_arc_t *a) {
    if (a) atomic_fetch_add_explicit(&a->refcnt, 1u, memory_order_relaxed);
    return a;
}
void cddb_entity_arc_release(cddb_entity_arc_t *a) {
    if (a && atomic_fetch_sub_explicit(&a->refcnt, 1u, memory_order_acq_rel) == 1u) {
        cddb_entity_destroy(&a->entity); free(a);
    }
}

void cddb_write_cmd_destroy(cddb_write_cmd_t *c) {
    if (!c) return;
    if (c->kind == CDDB_CMD_INSERT) cddb_entity_destroy(&c->entity);
    else if (c->kind == CDDB_CMD_BATCH_INSERT) {
        for (size_t i = 0; i < c->batch_len; i++) cddb_entity_destroy(&c->batch[i]);
        free(c->batch); c->batch = NULL; c->batch_len = 0u;
    }
}

cddb_write_cmd_t cddb_cmd_insert(const cddb_entity_t *e) {
    cddb_write_cmd_t c = { CDDB_CMD_INSERT, {0}, NULL, 0u, 0u };
    if (e) (void)cddb_entity_clone(&c.entity, e);
    return c;
}
cddb_write_cmd_t cddb_cmd_batch_insert(const cddb_entity_t *items, size_t len) {
    cddb_write_cmd_t c = { CDDB_CMD_BATCH_INSERT, {0}, NULL, 0u, 0u };
    if (items && len && (c.batch = (cddb_entity_t *)calloc(len, sizeof(cddb_entity_t)))) {
        for (size_t i = 0; i < len; i++) {
            if (!cddb_entity_clone(&c.batch[i], &items[i])) { c.batch_len = i; cddb_write_cmd_destroy(&c); return c; }
        }
        c.batch_len = len;
    }
    return c;
}
cddb_write_cmd_t cddb_cmd_delete(uint64_t eid) { return (cddb_write_cmd_t){ CDDB_CMD_DELETE, {0}, NULL, 0u, eid }; }

bool cddb_write_cmd_clone(cddb_write_cmd_t *d, const cddb_write_cmd_t *s) {
    if (!d || !s) return false;
    *d = (cddb_write_cmd_t){ s->kind, {0}, NULL, 0u, s->entity_id };
    if (s->kind == CDDB_CMD_INSERT) return cddb_entity_clone(&d->entity, &s->entity);
    if (s->kind == CDDB_CMD_DELETE || !s->batch_len) return true;
    d->batch = (cddb_entity_t *)calloc(s->batch_len, sizeof(cddb_entity_t));
    if (!d->batch) return false;
    for (size_t i = 0; i < s->batch_len; i++) {
        if (!cddb_entity_clone(&d->batch[i], &s->batch[i])) { d->batch_len = i; cddb_write_cmd_destroy(d); return false; }
    }
    d->batch_len = s->batch_len;
    return true;
}

bool cddb_write_cmd_encode(const cddb_write_cmd_t *c, cddb_buf_t *out) {
    if (!c || !out || !cddb_buf_push_u8(out, (uint8_t)c->kind)) return false;
    if (c->kind == CDDB_CMD_INSERT) return cddb_entity_encode(&c->entity, out);
    if (c->kind == CDDB_CMD_DELETE) return cddb_buf_push_u64(out, c->entity_id);
    if (c->kind != CDDB_CMD_BATCH_INSERT || c->batch_len > UINT32_MAX || !cddb_buf_push_u32(out, (uint32_t)c->batch_len)) return false;
    for (size_t i = 0; i < c->batch_len; i++) if (!cddb_entity_encode(&c->batch[i], out)) return false;
    return true;
}

bool cddb_write_cmd_decode(const uint8_t *buf, size_t len, cddb_write_cmd_t *out) {
    if (!buf || !len || !out) return false;
    memset(out, 0, sizeof(*out));
    uint8_t tag = buf[0]; size_t pos = 1u;
    if (tag == 0u) { out->kind = CDDB_CMD_INSERT; if (!cddb_entity_decode_from(buf, len, &pos, &out->entity)) return false; }
    else if (tag == 2u) { out->kind = CDDB_CMD_DELETE; if (!cddb_read_u64(buf, len, &pos, &out->entity_id)) return false; }
    else if (tag == 1u) {
        out->kind = CDDB_CMD_BATCH_INSERT; uint32_t cnt = 0u;
        if (!cddb_read_u32(buf, len, &pos, &cnt) || (size_t)cnt > len - pos) return false;
        if (cnt) {
            if (!(out->batch = (cddb_entity_t *)calloc(cnt, sizeof(cddb_entity_t)))) return false;
            for (uint32_t i = 0; i < cnt; i++) {
                if (!cddb_entity_decode_from(buf, len, &pos, &out->batch[i])) { out->batch_len = i; cddb_write_cmd_destroy(out); return false; }
            }
            out->batch_len = cnt;
        }
    } else return false;
    if (pos != len) { cddb_write_cmd_destroy(out); return false; }
    return true;
}

cddb_signal_t *cddb_signal_new(void) {
    cddb_signal_t *s = (cddb_signal_t *)calloc(1u, sizeof(cddb_signal_t));
    if (s) { atomic_init(&s->refcnt, 1u); pthread_mutex_init(&s->mu, NULL); pthread_cond_init(&s->cv, NULL); }
    return s;
}
cddb_signal_t *cddb_signal_retain(cddb_signal_t *s) { if (s) atomic_fetch_add_explicit(&s->refcnt, 1u, memory_order_relaxed); return s; }
void cddb_signal_release(cddb_signal_t *s) {
    if (s && atomic_fetch_sub_explicit(&s->refcnt, 1u, memory_order_acq_rel) == 1u) {
        pthread_cond_destroy(&s->cv); pthread_mutex_destroy(&s->mu); free(s);
    }
}
void cddb_signal_complete(cddb_signal_t *s, bool ok, size_t val, const char *err) {
    if (!s) return;
    pthread_mutex_lock(&s->mu);
    if (!s->done) { s->done = true; s->ok = ok; s->value = val; if (err) snprintf(s->err, sizeof(s->err), "%s", err); pthread_cond_broadcast(&s->cv); }
    pthread_mutex_unlock(&s->mu);
}
bool cddb_signal_is_done(cddb_signal_t *s) { if (!s) return false; pthread_mutex_lock(&s->mu); bool d = s->done; pthread_mutex_unlock(&s->mu); return d; }
bool cddb_signal_wait(cddb_signal_t *s, size_t *out_val) {
    if (!s) return false;
    pthread_mutex_lock(&s->mu);
    while (!s->done) pthread_cond_wait(&s->cv, &s->mu);
    bool ok = s->ok; if (out_val) *out_val = s->value;
    pthread_mutex_unlock(&s->mu);
    return ok;
}
