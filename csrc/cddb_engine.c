#define _POSIX_C_SOURCE 200809L
#include "cddb.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/types.h>
#include <time.h>

static char *eng_strdup(const char *s) {
    size_t n = strlen(s);
    char *out = (char *)malloc(n + 1u);
    if (!out) return NULL;
    memcpy(out, s, n + 1u);
    return out;
}

static char *eng_join_path(const char *dir, const char *leaf) {
    size_t dl = strlen(dir);
    while (dl > 0u && dir[dl - 1u] == '/') dl--;
    size_t ll = strlen(leaf);
    char *out = (char *)malloc(dl + 1u + ll + 1u);
    if (!out) return NULL;
    if (dl > 0u) memcpy(out, dir, dl);
    out[dl] = '/';
    memcpy(out + dl + 1u, leaf, ll + 1u);
    return out;
}

/* =========================================================================
 * ColdCache & TtlEntityCache (via DualCache-FF)
 * ========================================================================= */
static void arc_ptr_clone(void *dst, const void *src, size_t sz, void *ctx) {
    (void)sz; (void)ctx;
    cddb_entity_arc_t *p = NULL;
    memcpy(&p, src, sizeof(p));
    p = cddb_entity_arc_retain(p);
    memcpy(dst, &p, sizeof(p));
}

static void arc_ptr_drop(void *ptr, size_t sz, void *ctx) {
    (void)sz; (void)ctx;
    cddb_entity_arc_t *p = NULL;
    memcpy(&p, ptr, sizeof(p));
    cddb_entity_arc_release(p);
}

static dc_cache_config_t make_cold_cfg(bool daemon_mode) {
    dc_cache_config_t cfg = dc_cache_config_default(sizeof(cddb_cache_key_t), sizeof(cddb_entity_arc_t *));
    cfg.sets = CDDB_COLD_SETS;
    cfg.ways = CDDB_COLD_WAYS;
    cfg.tls_cap = CDDB_COLD_TLS_CAP;
    cfg.total_cap = CDDB_COLD_TOTAL_CAP;
    cfg.max_threads = CDDB_MAX_THREADS;
    cfg.val_clone_fn = arc_ptr_clone;
    cfg.val_drop_fn = arc_ptr_drop;
    cfg.enable_daemon = daemon_mode;
    return cfg;
}

bool cddb_cold_cache_init(cddb_cold_cache_t *cc, cddb_cache_config_t cfg) {
    if (!cc) return false;
    dc_cache_config_t dcfg = make_cold_cfg(cfg.daemon_mode);
    return dc_cache_init(&cc->inner, &dcfg);
}

bool cddb_cold_cache_insert(
    cddb_cold_cache_t *cc, uint32_t pid, cddb_entity_arc_t *ent, dc_tls_handle_t *h) {
    if (!cc || !ent || !h) return false;
    cddb_cache_key_t k = { pid, 0u, ent->entity.entity_id };
    return dc_cache_insert(&cc->inner, &k, &ent, h);
}

cddb_entity_arc_t *cddb_cold_cache_get(
    cddb_cold_cache_t *cc, uint32_t pid, uint64_t eid, dc_tls_handle_t *h) {
    if (!cc || !h) return NULL;
    cddb_cache_key_t k = { pid, 0u, eid };
    cddb_entity_arc_t *out = NULL;
    return dc_cache_get(&cc->inner, &k, h, &out) ? out : NULL;
}

typedef struct {
    void (*cb)(const cddb_entity_t *e, void *ctx);
    void *ctx;
} cold_with_ctx_t;

static void cold_with_trampoline(const void *val, void *ctx) {
    cold_with_ctx_t *w = (cold_with_ctx_t *)ctx;
    cddb_entity_arc_t *arc = NULL;
    memcpy(&arc, val, sizeof(arc));
    if (arc && w->cb) w->cb(&arc->entity, w->ctx);
}

bool cddb_cold_cache_get_with(
    cddb_cold_cache_t *cc, uint32_t pid, uint64_t eid, dc_tls_handle_t *h,
    void (*cb)(const cddb_entity_t *e, void *ctx), void *ctx) {
    if (!cc || !h || !cb) return false;
    cddb_cache_key_t k = { pid, 0u, eid };
    cold_with_ctx_t w = { cb, ctx };
    return dc_cache_get_with(&cc->inner, &k, h, cold_with_trampoline, &w);
}

bool cddb_ttl_cache_init(cddb_ttl_cache_t *tc, cddb_cache_config_t cfg) {
    if (!tc) return false;
    dc_cache_config_t dcfg = make_cold_cfg(cfg.daemon_mode);
    return dc_ttl_cache_init(&tc->inner, &dcfg);
}

bool cddb_ttl_cache_insert(
    cddb_ttl_cache_t *tc, uint32_t pid, cddb_entity_arc_t *ent,
    uint64_t ttl_ticks, uint64_t now_tick, dc_tls_handle_t *h) {
    if (!tc || !ent || !h) return false;
    cddb_cache_key_t k = { pid, 0u, ent->entity.entity_id };
    (void)dc_ttl_cache_remove(&tc->inner, &k, h);
    return dc_ttl_cache_insert_at(&tc->inner, &k, &ent, ttl_ticks, now_tick, h);
}

cddb_entity_arc_t *cddb_ttl_cache_get_live(
    cddb_ttl_cache_t *tc, uint32_t pid, uint64_t eid, uint64_t now_tick, dc_tls_handle_t *h) {
    if (!tc || !h) return NULL;
    cddb_cache_key_t k = { pid, 0u, eid };
    cddb_entity_arc_t *out = NULL;
    return dc_ttl_cache_get(&tc->inner, &k, h, now_tick, &out) ? out : NULL;
}

bool cddb_ttl_cache_next_deadline(cddb_ttl_cache_t *tc, uint64_t *out_tick) {
    if (!tc) return false;
    dc_spin_mutex_lock(&tc->inner.wheel_lock);
    bool ok = dc_timer_wheel_next_deadline_tick(&tc->inner.wheel, out_tick);
    dc_spin_mutex_unlock(&tc->inner.wheel_lock);
    return ok;
}

/* =========================================================================
 * CompressedWarmStore (RCU + DualCache-FF BitPackedU64Page / LosslessF64)
 * ========================================================================= */
typedef struct {
    atomic_uint_fast32_t refcnt;
    dc_cold_page_t page;
} warm_page_rc_t;

typedef struct {
    char *key;
    warm_page_rc_t *page;
} warm_entry_t;

typedef struct {
    warm_entry_t *items;
    size_t len;
    size_t cap;
    dc_cold_tier_stats_t stats;
} warm_snap_t;

static warm_page_rc_t *warm_page_retain(warm_page_rc_t *p) {
    if (p) atomic_fetch_add_explicit(&p->refcnt, 1u, memory_order_relaxed);
    return p;
}

static void warm_page_release(warm_page_rc_t *p) {
    if (p && atomic_fetch_sub_explicit(&p->refcnt, 1u, memory_order_acq_rel) == 1u) {
        dc_cold_page_destroy(&p->page);
        free(p);
    }
}

static void warm_snap_destroy(warm_snap_t *s) {
    if (!s) return;
    for (size_t i = 0; i < s->len; i++) {
        free(s->items[i].key);
        warm_page_release(s->items[i].page);
    }
    free(s->items);
    free(s);
}

static void warm_snap_drop_cb(void *ptr) { warm_snap_destroy((warm_snap_t *)ptr); }

static warm_snap_t *warm_snap_clone(const warm_snap_t *src) {
    warm_snap_t *dst = (warm_snap_t *)calloc(1u, sizeof(warm_snap_t));
    if (!dst) return NULL;
    dst->stats = src->stats;
    if (src->len > 0u) {
        dst->items = (warm_entry_t *)calloc(src->len, sizeof(warm_entry_t));
        if (!dst->items) { free(dst); return NULL; }
        dst->cap = src->len;
        for (size_t i = 0; i < src->len; i++) {
            dst->items[i].key = eng_strdup(src->items[i].key);
            if (!dst->items[i].key) { dst->len = i; warm_snap_destroy(dst); return NULL; }
            dst->items[i].page = warm_page_retain(src->items[i].page);
            dst->len++;
        }
    }
    return dst;
}

static ssize_t warm_find(const warm_snap_t *s, const char *key) {
    for (size_t i = 0; i < s->len; i++) {
        if (strcmp(s->items[i].key, key) == 0) return (ssize_t)i;
    }
    return -1;
}

bool cddb_warm_store_init(cddb_warm_store_t *ws, dc_qsbr_collector_t *shared_collector) {
    if (!ws) return false;
    memset(ws, 0, sizeof(*ws));
    if (shared_collector) {
        ws->collector = shared_collector;
        ws->owns_collector = false;
    } else {
        ws->collector = (dc_qsbr_collector_t *)calloc(1u, sizeof(dc_qsbr_collector_t));
        if (!ws->collector || !dc_qsbr_collector_init(ws->collector, CDDB_MAX_THREADS)) {
            free(ws->collector);
            ws->collector = NULL;
            return false;
        }
        ws->owns_collector = true;
    }
    warm_snap_t *s_pub = (warm_snap_t *)calloc(1u, sizeof(warm_snap_t));
    warm_snap_t *s_wr = (warm_snap_t *)calloc(1u, sizeof(warm_snap_t));
    if (!s_pub || !s_wr) {
        free(s_pub); free(s_wr);
        if (ws->owns_collector) { dc_qsbr_collector_destroy(ws->collector); free(ws->collector); }
        return false;
    }
    dc_rcu_cell_init(&ws->rcu, s_pub);
    dc_spin_mutex_init(&ws->writer_lock);
    ws->writer_snap = s_wr;
    return true;
}

void cddb_warm_store_destroy(cddb_warm_store_t *ws) {
    if (!ws) return;
    dc_rcu_cell_destroy(&ws->rcu, warm_snap_drop_cb);
    warm_snap_destroy((warm_snap_t *)ws->writer_snap);
    ws->writer_snap = NULL;
    if (ws->owns_collector && ws->collector) {
        dc_qsbr_collector_destroy(ws->collector);
        free(ws->collector);
    }
    ws->collector = NULL;
}

static bool warm_insert_page(cddb_warm_store_t *ws, const char *key, dc_cold_page_t page) {
    warm_page_rc_t *rc = (warm_page_rc_t *)calloc(1u, sizeof(warm_page_rc_t));
    if (!rc) { dc_cold_page_destroy(&page); return false; }
    atomic_init(&rc->refcnt, 1u);
    rc->page = page;

    size_t nraw = 0u, npay = 0u, ncomp = 0u;
    dc_cold_page_sizes(&rc->page, &nraw, &npay, &ncomp);

    dc_spin_mutex_lock(&ws->writer_lock);
    warm_snap_t *st = (warm_snap_t *)ws->writer_snap;
    st->stats.demotions++;
    ssize_t idx = warm_find(st, key);
    if (idx >= 0) {
        size_t oraw = 0u, opay = 0u, ocomp = 0u;
        dc_cold_page_sizes(&st->items[idx].page->page, &oraw, &opay, &ocomp);
        st->stats.raw_bytes -= oraw;
        st->stats.payload_bytes -= opay;
        st->stats.compressed_bytes -= ocomp;
        warm_page_release(st->items[idx].page);
        st->items[idx].page = rc;
    } else {
        if (st->len == st->cap) {
            size_t ncap = st->cap ? st->cap * 2u : 8u;
            warm_entry_t *ni = (warm_entry_t *)realloc(st->items, ncap * sizeof(warm_entry_t));
            if (!ni) { dc_spin_mutex_unlock(&ws->writer_lock); warm_page_release(rc); return false; }
            st->items = ni;
            st->cap = ncap;
        }
        char *dk = eng_strdup(key);
        if (!dk) { dc_spin_mutex_unlock(&ws->writer_lock); warm_page_release(rc); return false; }
        st->items[st->len++] = (warm_entry_t){ dk, rc };
    }
    st->stats.raw_bytes += nraw;
    st->stats.payload_bytes += npay;
    st->stats.compressed_bytes += ncomp;
    st->stats.pages = st->len;

    warm_snap_t *pub = warm_snap_clone(st);
    bool ok = (pub != NULL);
    if (ok) (void)dc_rcu_cell_swap(&ws->rcu, pub, ws->collector, warm_snap_drop_cb);
    dc_spin_mutex_unlock(&ws->writer_lock);
    (void)dc_qsbr_collector_collect(ws->collector);
    return ok;
}

bool cddb_warm_store_publish_u32(
    cddb_warm_store_t *ws, const char *key, const uint32_t *vals, size_t len,
    size_t *out_raw_bytes, size_t *out_comp_bytes) {
    if (!ws || !key || (!vals && len > 0u)) return false;
    uint64_t *wide = len ? (uint64_t *)malloc(len * sizeof(uint64_t)) : NULL;
    if (len && !wide) return false;
    for (size_t i = 0; i < len; i++) wide[i] = (uint64_t)vals[i];
    dc_cold_page_t page;
    memset(&page, 0, sizeof(page));
    page.kind = DC_COLD_BITPACKED_U64;
    bool ok = dc_bitpacked_u64_encode(&page.u.bp64, wide, len);
    free(wide);
    if (!ok) return false;
    if (out_raw_bytes) *out_raw_bytes = len * sizeof(uint32_t);
    if (out_comp_bytes) *out_comp_bytes = dc_bitpacked_u64_compressed_bytes(&page.u.bp64);
    return warm_insert_page(ws, key, page);
}

bool cddb_warm_store_publish_f64(
    cddb_warm_store_t *ws, const char *key, const double *vals, size_t len,
    size_t *out_raw_bytes, size_t *out_comp_bytes) {
    if (!ws || !key || (!vals && len > 0u)) return false;
    dc_cold_page_t page;
    memset(&page, 0, sizeof(page));
    page.kind = DC_COLD_LOSSLESS_F64;
    if (!dc_lossless_f64_encode(&page.u.flt, vals, len)) return false;
    size_t r = 0u, p = 0u, c = 0u;
    dc_cold_page_sizes(&page, &r, &p, &c);
    if (out_raw_bytes) *out_raw_bytes = r;
    if (out_comp_bytes) *out_comp_bytes = c;
    return warm_insert_page(ws, key, page);
}

static bool warm_get_u32_guarded(
    const cddb_warm_store_t *ws, const char *key, size_t idx, const dc_qsbr_guard_t *g, uint32_t *out) {
    const warm_snap_t *s = (const warm_snap_t *)dc_rcu_cell_load(&ws->rcu, g);
    ssize_t pos = s ? warm_find(s, key) : -1;
    if (pos < 0) return false;
    const dc_cold_page_t *pg = &s->items[pos].page->page;
    if (pg->kind != DC_COLD_BITPACKED_U64) return false;
    uint64_t v = 0ULL;
    if (!dc_bitpacked_u64_get(&pg->u.bp64, idx, &v) || v > UINT32_MAX) return false;
    *out = (uint32_t)v;
    return true;
}

bool cddb_warm_store_get_u32_at(cddb_warm_store_t *ws, const char *key, size_t idx, uint32_t *out) {
    if (!ws || !key || !out) return false;
    dc_qsbr_participant_t part;
    if (!dc_qsbr_register(&ws->collector->domain, &part)) return false;
    dc_qsbr_guard_t g = dc_qsbr_pin(&part);
    bool ok = warm_get_u32_guarded(ws, key, idx, &g, out);
    dc_qsbr_unpin(&g);
    dc_qsbr_unregister(&part);
    return ok;
}

bool cddb_warm_store_decode_u32(
    cddb_warm_store_t *ws, const char *key, uint32_t **out_vals, size_t *out_len) {
    *out_vals = NULL; *out_len = 0u;
    if (!ws || !key) return false;
    dc_qsbr_participant_t part;
    if (!dc_qsbr_register(&ws->collector->domain, &part)) return false;
    dc_qsbr_guard_t g = dc_qsbr_pin(&part);
    const warm_snap_t *s = (const warm_snap_t *)dc_rcu_cell_load(&ws->rcu, &g);
    ssize_t pos = s ? warm_find(s, key) : -1;
    bool ok = false;
    if (pos >= 0 && s->items[pos].page->page.kind == DC_COLD_BITPACKED_U64) {
        const dc_bitpacked_u64_page_t *bp = &s->items[pos].page->page.u.bp64;
        size_t n = bp->len;
        uint64_t *wide = n ? (uint64_t *)malloc(n * sizeof(uint64_t)) : NULL;
        uint32_t *narrow = n ? (uint32_t *)malloc(n * sizeof(uint32_t)) : NULL;
        if ((!n || (wide && narrow)) && dc_bitpacked_u64_decode_all(bp, wide)) {
            ok = true;
            for (size_t i = 0; i < n; i++) {
                if (wide[i] > UINT32_MAX) { ok = false; break; }
                narrow[i] = (uint32_t)wide[i];
            }
            if (ok) { *out_vals = narrow; *out_len = n; narrow = NULL; }
        }
        free(wide);
        free(narrow);
    }
    dc_qsbr_unpin(&g);
    dc_qsbr_unregister(&part);
    return ok;
}

bool cddb_warm_store_decode_f64(
    cddb_warm_store_t *ws, const char *key, double **out_vals, size_t *out_len) {
    *out_vals = NULL; *out_len = 0u;
    if (!ws || !key) return false;
    dc_qsbr_participant_t part;
    if (!dc_qsbr_register(&ws->collector->domain, &part)) return false;
    dc_qsbr_guard_t g = dc_qsbr_pin(&part);
    const warm_snap_t *s = (const warm_snap_t *)dc_rcu_cell_load(&ws->rcu, &g);
    ssize_t pos = s ? warm_find(s, key) : -1;
    bool ok = false;
    if (pos >= 0 && s->items[pos].page->page.kind == DC_COLD_LOSSLESS_F64) {
        const dc_lossless_float_page_t *lp = &s->items[pos].page->page.u.flt;
        size_t n = lp->len;
        double *arr = n ? (double *)malloc(n * sizeof(double)) : NULL;
        if ((!n || arr) && dc_lossless_f64_decode_all(lp, arr)) {
            *out_vals = arr; *out_len = n; ok = true;
        } else {
            free(arr);
        }
    }
    dc_qsbr_unpin(&g);
    dc_qsbr_unregister(&part);
    return ok;
}

bool cddb_warm_store_remove(cddb_warm_store_t *ws, const char *key) {
    if (!ws || !key) return false;
    dc_spin_mutex_lock(&ws->writer_lock);
    warm_snap_t *st = (warm_snap_t *)ws->writer_snap;
    ssize_t idx = warm_find(st, key);
    if (idx < 0) { dc_spin_mutex_unlock(&ws->writer_lock); return false; }
    size_t oraw = 0u, opay = 0u, ocomp = 0u;
    dc_cold_page_sizes(&st->items[idx].page->page, &oraw, &opay, &ocomp);
    st->stats.raw_bytes -= oraw;
    st->stats.payload_bytes -= opay;
    st->stats.compressed_bytes -= ocomp;
    free(st->items[idx].key);
    warm_page_release(st->items[idx].page);
    st->items[idx] = st->items[--st->len];
    st->stats.pages = st->len;
    warm_snap_t *pub = warm_snap_clone(st);
    if (pub) (void)dc_rcu_cell_swap(&ws->rcu, pub, ws->collector, warm_snap_drop_cb);
    dc_spin_mutex_unlock(&ws->writer_lock);
    (void)dc_qsbr_collector_collect(ws->collector);
    return true;
}

size_t cddb_warm_store_len(cddb_warm_store_t *ws) {
    return cddb_warm_store_stats(ws).pages;
}

dc_cold_tier_stats_t cddb_warm_store_stats(cddb_warm_store_t *ws) {
    dc_cold_tier_stats_t z = {0};
    if (!ws) return z;
    dc_qsbr_participant_t part;
    if (!dc_qsbr_register(&ws->collector->domain, &part)) return z;
    dc_qsbr_guard_t g = dc_qsbr_pin(&part);
    const warm_snap_t *s = (const warm_snap_t *)dc_rcu_cell_load(&ws->rcu, &g);
    if (s) z = s->stats;
    dc_qsbr_unpin(&g);
    dc_qsbr_unregister(&part);
    return z;
}

bool cddb_warm_read_handle_init(cddb_warm_read_handle_t *rh, cddb_warm_store_t *ws) {
    if (!rh || !ws) return false;
    rh->store = ws;
    rh->valid = dc_qsbr_register(&ws->collector->domain, &rh->part);
    return rh->valid;
}

void cddb_warm_read_handle_destroy(cddb_warm_read_handle_t *rh) {
    if (rh && rh->valid) { dc_qsbr_unregister(&rh->part); rh->valid = false; }
}

bool cddb_warm_read_handle_get_u32_at(
    cddb_warm_read_handle_t *rh, const char *key, size_t idx, uint32_t *out) {
    if (!rh || !rh->valid || !key || !out) return false;
    dc_qsbr_guard_t g = dc_qsbr_pin(&rh->part);
    bool ok = warm_get_u32_guarded(rh->store, key, idx, &g, out);
    dc_qsbr_unpin(&g);
    return ok;
}

/* =========================================================================
 * EmbeddedDb & ReadHandle
 * ========================================================================= */
static bool embedded_open_internal(
    cddb_embedded_db_t *db, const char *dir_path, cddb_fs_t *fs, bool owns_fs,
    cddb_wal_t *wal, uint32_t pid) {
    memset(db, 0, sizeof(*db));
    db->fs = fs;
    db->owns_fs = owns_fs;
    db->wal = wal;
    db->partition_id = pid;
    if (!cddb_table_init(&db->table, CDDB_MAX_THREADS) ||
        !cddb_storage_open(&db->storage, dir_path, fs) ||
        !cddb_recover_into_table(&db->storage, wal, &db->table) ||
        !cddb_cold_cache_init(&db->cold_cache, (cddb_cache_config_t){ false }) ||
        !cddb_ttl_cache_init(&db->ttl_cache, (cddb_cache_config_t){ false }) ||
        !cddb_warm_store_init(&db->warm_store, &db->table.collector)) {
        cddb_embedded_destroy(db);
        return false;
    }
    return true;
}

bool cddb_embedded_open(
    cddb_embedded_db_t *db, const char *dir_path, cddb_wal_mode_t wal_mode, uint32_t interval_ms) {
    if (!db || !dir_path) return false;
    cddb_fs_t *fs = cddb_std_fs_new();
    if (!fs || !fs->create_dir_all(fs, dir_path)) { cddb_fs_destroy(fs); return false; }
    char *wpath = eng_join_path(dir_path, "wal.log");
    cddb_wal_t *wal = wpath ? ((wal_mode == CDDB_WAL_NOOP) ? cddb_wal_noop_new()
                             : cddb_wal_std_new(wpath, fs, wal_mode, interval_ms)) : NULL;
    free(wpath);
    if (!wal) { cddb_fs_destroy(fs); return false; }
    return embedded_open_internal(db, dir_path, fs, true, wal, 0u);
}

bool cddb_embedded_open_memory(
    cddb_embedded_db_t *db, const char *dir_path, cddb_fs_t *fs, bool use_wal) {
    if (!db || !dir_path || !fs) return false;
    char *wpath = eng_join_path(dir_path, "wal.log");
    cddb_wal_t *wal = wpath ? (use_wal ? cddb_wal_memory_new(wpath, fs) : cddb_wal_noop_new()) : NULL;
    free(wpath);
    if (!wal) return false;
    return embedded_open_internal(db, dir_path, fs, false, wal, 0u);
}

void cddb_embedded_destroy(cddb_embedded_db_t *db) {
    if (!db) return;
    cddb_warm_store_destroy(&db->warm_store);
    cddb_ttl_cache_destroy(&db->ttl_cache);
    cddb_cold_cache_destroy(&db->cold_cache);
    cddb_storage_destroy(&db->storage);
    cddb_table_destroy(&db->table);
    cddb_wal_destroy(db->wal);
    if (db->owns_fs) cddb_fs_destroy(db->fs);
    memset(db, 0, sizeof(*db));
}

bool cddb_embedded_apply_batch(cddb_embedded_db_t *db, const cddb_write_cmd_t *cmds, size_t count) {
    if (!db) return false;
    if (count == 0u) return true;
    return cddb_wal_append(db->wal, cmds, count) &&
           cddb_storage_append_batch(&db->storage, cmds, count) &&
           cddb_table_apply_batch(&db->table, cmds, count);
}

bool cddb_embedded_insert_entity(cddb_embedded_db_t *db, const cddb_entity_t *e) {
    if (!db || !e) return false;
    cddb_write_cmd_t cmd = cddb_cmd_insert(e);
    bool ok = cddb_embedded_apply_batch(db, &cmd, 1u);
    cddb_write_cmd_destroy(&cmd);
    return ok;
}

bool cddb_embedded_delete(cddb_embedded_db_t *db, uint64_t entity_id) {
    if (!db) return false;
    cddb_write_cmd_t cmd = cddb_cmd_delete(entity_id);
    return cddb_embedded_apply_batch(db, &cmd, 1u);
}

bool cddb_embedded_get_int(cddb_embedded_db_t *db, uint64_t entity_id, const char *attr, uint32_t *out) {
    cddb_read_handle_t rh;
    if (!cddb_read_handle_init(&rh, db)) return false;
    bool ok = cddb_read_handle_get_int(&rh, entity_id, attr, out);
    cddb_read_handle_destroy(&rh);
    return ok;
}

bool cddb_embedded_get_entity(cddb_embedded_db_t *db, uint64_t entity_id, cddb_entity_t *out) {
    if (!db || !out) return false;
    return cddb_table_snapshot_entity(&db->table, entity_id, out) ||
           cddb_storage_read_entity(&db->storage, entity_id, out);
}

cddb_entity_arc_t *cddb_embedded_get_entity_tiered(
    cddb_embedded_db_t *db, uint64_t entity_id, dc_tls_handle_t *h) {
    if (!db || !h) return NULL;
    cddb_entity_t tmp;
    if (cddb_table_snapshot_entity(&db->table, entity_id, &tmp)) {
        cddb_entity_arc_t *arc = cddb_entity_arc_new(&tmp);
        cddb_entity_destroy(&tmp);
        return arc;
    }
    cddb_entity_arc_t *cached = cddb_cold_cache_get(&db->cold_cache, db->partition_id, entity_id, h);
    if (cached) return cached;
    if (!cddb_storage_read_entity(&db->storage, entity_id, &tmp)) return NULL;
    cddb_entity_arc_t *arc = cddb_entity_arc_new(&tmp);
    cddb_entity_destroy(&tmp);
    if (arc) (void)cddb_cold_cache_insert(&db->cold_cache, db->partition_id, arc, h);
    return arc;
}

bool cddb_embedded_get_entity_tiered_with(
    cddb_embedded_db_t *db, uint64_t entity_id, dc_tls_handle_t *h,
    void (*cb)(const cddb_entity_t *e, void *ctx), void *ctx) {
    if (!db || !h || !cb) return false;
    cddb_entity_t tmp;
    if (cddb_table_snapshot_entity(&db->table, entity_id, &tmp)) {
        cb(&tmp, ctx);
        cddb_entity_destroy(&tmp);
        return true;
    }
    if (cddb_cold_cache_get_with(&db->cold_cache, db->partition_id, entity_id, h, cb, ctx)) return true;
    if (!cddb_storage_read_entity(&db->storage, entity_id, &tmp)) return false;
    cddb_entity_arc_t *arc = cddb_entity_arc_new(&tmp);
    cddb_entity_destroy(&tmp);
    if (!arc) return false;
    cb(&arc->entity, ctx);
    (void)cddb_cold_cache_insert(&db->cold_cache, db->partition_id, arc, h);
    cddb_entity_arc_release(arc);
    return true;
}

bool cddb_embedded_insert_with_ttl(
    cddb_embedded_db_t *db, const cddb_entity_t *e,
    uint64_t ttl_ticks, uint64_t now_tick, dc_tls_handle_t *h) {
    if (!db || !e || !h) return false;
    cddb_entity_arc_t *arc = cddb_entity_arc_new(e);
    if (!arc) return false;
    bool ok = cddb_embedded_insert_entity(db, e) &&
              cddb_ttl_cache_insert(&db->ttl_cache, db->partition_id, arc, ttl_ticks, now_tick, h);
    cddb_entity_arc_release(arc);
    return ok;
}

bool cddb_embedded_compress_u32_warm(
    cddb_embedded_db_t *db, const char *attr, size_t *out_raw, size_t *out_comp) {
    if (!db || !attr) return false;
    dc_qsbr_participant_t part;
    if (!dc_qsbr_register(&db->table.collector.domain, &part)) return false;
    dc_qsbr_guard_t g = dc_qsbr_pin(&part);
    const cddb_table_snap_t *snap = cddb_table_load_snap(&db->table, &g);
    const cddb_col_t *col = cddb_snap_find_col(snap, CDDB_COL_U32, attr, &g);
    uint32_t *vals = NULL;
    size_t n = col ? cddb_col_collect_valid_u32(col, &vals) : 0u;
    bool found = (col != NULL);
    dc_qsbr_unpin(&g);
    dc_qsbr_unregister(&part);
    if (!found) return false;
    bool ok = cddb_warm_store_publish_u32(&db->warm_store, attr, vals, n, out_raw, out_comp);
    free(vals);
    return ok;
}

bool cddb_embedded_compact(cddb_embedded_db_t *db, size_t *out_live) {
    return db && cddb_wal_sync(db->wal) &&
           cddb_storage_compact(&db->storage, out_live) &&
           cddb_wal_truncate(db->wal);
}

void cddb_embedded_execute_batch(
    cddb_embedded_db_t *db, const cddb_query_node_t *nodes, size_t count, cddb_query_cb cb, void *ctx) {
    if (!db) return;
    dc_qsbr_participant_t part;
    if (!dc_qsbr_register(&db->table.collector.domain, &part)) return;
    dc_qsbr_guard_t g = dc_qsbr_pin(&part);
    uint32_t *scratch = NULL;
    size_t scap = 0u;
    cddb_query_execute(&g, &db->table, &scratch, &scap, nodes, count, cb, ctx);
    free(scratch);
    dc_qsbr_unpin(&g);
    dc_qsbr_unregister(&part);
}

bool cddb_embedded_query(
    cddb_embedded_db_t *db, const char *dsl, cddb_query_cb cb, void *ctx, cddb_parse_error_t *err) {
    cddb_parsed_query_t pq;
    if (!cddb_parse_query(dsl, &pq, err)) return false;
    cddb_embedded_execute_batch(db, pq.nodes, pq.len, cb, ctx);
    cddb_parsed_query_destroy(&pq);
    return true;
}

bool cddb_read_handle_init(cddb_read_handle_t *rh, cddb_embedded_db_t *db) {
    if (!rh || !db) return false;
    memset(rh, 0, sizeof(*rh));
    rh->db = db;
    rh->valid = dc_qsbr_register(&db->table.collector.domain, &rh->part);
    return rh->valid;
}

void cddb_read_handle_destroy(cddb_read_handle_t *rh) {
    if (!rh) return;
    if (rh->valid) { dc_qsbr_unregister(&rh->part); rh->valid = false; }
    free(rh->scratch);
    rh->scratch = NULL;
    rh->scap = 0u;
}

bool cddb_read_handle_get_int(cddb_read_handle_t *rh, uint64_t eid, const char *attr, uint32_t *out) {
    if (!rh || !rh->valid || !attr || !out) return false;
    dc_qsbr_guard_t g = dc_qsbr_pin(&rh->part);
    const cddb_table_snap_t *snap = cddb_table_load_snap(&rh->db->table, &g);
    uint64_t row = 0ULL;
    bool ok = false;
    if (snap && cddb_sharded_idx_get(&snap->entity_to_row, eid, &row, NULL)) {
        const cddb_col_t *ic = cddb_snap_find_col(snap, CDDB_COL_U32, attr, &g);
        const uint32_t *v = ic ? cddb_col_get_u32(ic, (size_t)row) : NULL;
        if (v) { *out = *v; ok = true; }
    }
    dc_qsbr_unpin(&g);
    return ok;
}

bool cddb_read_handle_get_str(
    cddb_read_handle_t *rh, uint64_t eid, const char *attr,
    void (*cb)(const char *s, void *ctx), void *ctx) {
    if (!rh || !rh->valid || !attr || !cb) return false;
    dc_qsbr_guard_t g = dc_qsbr_pin(&rh->part);
    const cddb_table_snap_t *snap = cddb_table_load_snap(&rh->db->table, &g);
    uint64_t row = 0ULL;
    bool ok = false;
    if (snap && cddb_sharded_idx_get(&snap->entity_to_row, eid, &row, NULL)) {
        const cddb_col_t *sc = cddb_snap_find_col(snap, CDDB_COL_STR, attr, &g);
        const char *v = sc ? cddb_col_get_str(sc, (size_t)row) : NULL;
        if (v) { cb(v, ctx); ok = true; }
    }
    dc_qsbr_unpin(&g);
    return ok;
}

void cddb_read_handle_execute_batch(
    cddb_read_handle_t *rh, const cddb_query_node_t *nodes, size_t count, cddb_query_cb cb, void *ctx) {
    if (!rh || !rh->valid) return;
    dc_qsbr_guard_t g = dc_qsbr_pin(&rh->part);
    cddb_query_execute(&g, &rh->db->table, &rh->scratch, &rh->scap, nodes, count, cb, ctx);
    dc_qsbr_unpin(&g);
}

/* =========================================================================
 * Multi-Partition Dispatcher & PartitionWriter
 * ========================================================================= */
typedef enum {
    PMSG_WRITE = 0,
    PMSG_COMPACT = 1,
    PMSG_FLUSH = 2,
    PMSG_SHUTDOWN = 3
} pmsg_kind_t;

typedef struct {
    pmsg_kind_t kind;
    cddb_write_cmd_t cmd;
    cddb_signal_t *sig;
} part_msg_t;

static void part_msg_drop(void *ptr) {
    part_msg_t *m = (part_msg_t *)ptr;
    if (!m) return;
    if (m->kind == PMSG_WRITE) cddb_write_cmd_destroy(&m->cmd);
    if (m->sig) cddb_signal_release(m->sig);
}

struct cddb_partition_rt {
    atomic_uint_fast32_t refcnt;
    char *name;
    uint32_t partition_id;
    cddb_table_t table;
    cddb_storage_t storage;
    cddb_wal_t *wal;
    dc_bounded_queue_t queue;
    atomic_bool closed;
    atomic_bool worker_exited;
    pthread_mutex_t wake_mu;
    pthread_cond_t wake_cv;
    uint32_t group_interval_ms;
    cddb_cold_cache_t *cold_cache;
    bool cooperative_cache;
    pthread_t thread;
    bool thread_started;
};

static void part_rt_release(cddb_partition_rt_t *rt) {
    if (!rt || atomic_fetch_sub_explicit(&rt->refcnt, 1u, memory_order_acq_rel) != 1u) return;
    dc_bounded_queue_destroy(&rt->queue);
    cddb_storage_destroy(&rt->storage);
    cddb_table_destroy(&rt->table);
    cddb_wal_destroy(rt->wal);
    pthread_cond_destroy(&rt->wake_cv);
    pthread_mutex_destroy(&rt->wake_mu);
    free(rt->name);
    free(rt);
}

static uint64_t monotonic_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
}

static void *partition_worker_main(void *arg) {
    cddb_partition_rt_t *rt = (cddb_partition_rt_t *)arg;
    cddb_write_cmd_t *batch = (cddb_write_cmd_t *)calloc(256u, sizeof(cddb_write_cmd_t));
    size_t bcap = batch ? 256u : 0u;
    cddb_signal_t **csigs = NULL, **fsigs = NULL;
    size_t ccap = 0u, fcap = 0u;
    bool dirty_wal = false;
    uint64_t last_sync_ns = monotonic_ns();

    for (;;) {
        size_t blen = 0u, clen = 0u, flen = 0u;
        bool saw_shutdown = false, saw_compact = false;
        part_msg_t msg;
        while (blen < 1024u && dc_bounded_queue_pop(&rt->queue, &msg)) {
            if (msg.kind == PMSG_WRITE) {
                if (blen == bcap) {
                    size_t ncap = bcap ? bcap * 2u : 64u;
                    cddb_write_cmd_t *nb = (cddb_write_cmd_t *)realloc(batch, ncap * sizeof(cddb_write_cmd_t));
                    if (nb) { batch = nb; bcap = ncap; }
                }
                if (blen < bcap) batch[blen++] = msg.cmd;
                else cddb_write_cmd_destroy(&msg.cmd);
            } else if (msg.kind == PMSG_COMPACT) {
                saw_compact = true;
                if (msg.sig) {
                    if (clen == ccap) {
                        size_t ncap = ccap ? ccap * 2u : 8u;
                        cddb_signal_t **ns = (cddb_signal_t **)realloc(csigs, ncap * sizeof(cddb_signal_t *));
                        if (ns) { csigs = ns; ccap = ncap; }
                    }
                    if (clen < ccap) csigs[clen++] = msg.sig;
                    else cddb_signal_release(msg.sig);
                }
            } else if (msg.kind == PMSG_FLUSH) {
                if (msg.sig) {
                    if (flen == fcap) {
                        size_t ncap = fcap ? fcap * 2u : 8u;
                        cddb_signal_t **ns = (cddb_signal_t **)realloc(fsigs, ncap * sizeof(cddb_signal_t *));
                        if (ns) { fsigs = ns; fcap = ncap; }
                    }
                    if (flen < fcap) fsigs[flen++] = msg.sig;
                    else cddb_signal_release(msg.sig);
                }
            } else if (msg.kind == PMSG_SHUTDOWN) {
                saw_shutdown = true;
                break;
            }
        }

        bool had_work = (blen > 0u || saw_compact || clen > 0u || flen > 0u);
        if (blen > 0u) {
            (void)cddb_wal_append(rt->wal, batch, blen);
            (void)cddb_storage_append_batch(&rt->storage, batch, blen);
            (void)cddb_table_apply_batch(&rt->table, batch, blen);
            for (size_t i = 0; i < blen; i++) cddb_write_cmd_destroy(&batch[i]);
            if (rt->group_interval_ms > 0u) {
                uint64_t now = monotonic_ns();
                if (now - last_sync_ns >= (uint64_t)rt->group_interval_ms * 1000000ULL) {
                    (void)cddb_wal_sync(rt->wal);
                    dirty_wal = false;
                    last_sync_ns = now;
                } else {
                    dirty_wal = true;
                }
            }
            if (rt->cooperative_cache && rt->cold_cache) {
                (void)dc_cache_reclaim_step(&rt->cold_cache->inner, 256u);
            }
        }

        if (saw_compact) {
            size_t live = 0u;
            bool ok = cddb_wal_sync(rt->wal);
            if (ok) {
                dirty_wal = false;
                last_sync_ns = monotonic_ns();
                ok = cddb_storage_compact(&rt->storage, &live);
                if (ok) (void)cddb_wal_truncate(rt->wal);
            }
            for (size_t i = 0; i < clen; i++) {
                cddb_signal_complete(csigs[i], ok, live, ok ? NULL : "compact failed");
                cddb_signal_release(csigs[i]);
            }
        }

        if (flen > 0u || (saw_shutdown && dirty_wal)) {
            bool ok = cddb_wal_sync(rt->wal);
            if (ok) { dirty_wal = false; last_sync_ns = monotonic_ns(); }
            for (size_t i = 0; i < flen; i++) {
                cddb_signal_complete(fsigs[i], ok, 0u, ok ? NULL : "WAL sync failed");
                cddb_signal_release(fsigs[i]);
            }
        }

        if (saw_shutdown) {
            atomic_store_explicit(&rt->worker_exited, true, memory_order_seq_cst);
            atomic_thread_fence(memory_order_seq_cst);
            while (dc_bounded_queue_pop(&rt->queue, &msg)) {
                if ((msg.kind == PMSG_FLUSH || msg.kind == PMSG_COMPACT) && msg.sig) {
                    cddb_signal_complete(msg.sig, false, 0u, "Partition worker shut down");
                }
                part_msg_drop(&msg);
            }
            break;
        }

        if (had_work) continue;

        pthread_mutex_lock(&rt->wake_mu);
        if (atomic_load_explicit(&rt->queue.tail, memory_order_acquire) ==
            atomic_load_explicit(&rt->queue.head, memory_order_acquire)) {
            if (dirty_wal && rt->group_interval_ms > 0u) {
                uint64_t el = monotonic_ns() - last_sync_ns;
                uint64_t target = (uint64_t)rt->group_interval_ms * 1000000ULL;
                if (el >= target) {
                    pthread_mutex_unlock(&rt->wake_mu);
                    (void)cddb_wal_sync(rt->wal);
                    dirty_wal = false;
                    last_sync_ns = monotonic_ns();
                    continue;
                }
                struct timespec ts;
                clock_gettime(CLOCK_REALTIME, &ts);
                uint64_t rem = target - el;
                uint64_t ns = (uint64_t)ts.tv_nsec + rem;
                ts.tv_sec += (time_t)(ns / 1000000000ULL);
                ts.tv_nsec = (long)(ns % 1000000000ULL);
                (void)pthread_cond_timedwait(&rt->wake_cv, &rt->wake_mu, &ts);
            } else {
                pthread_cond_wait(&rt->wake_cv, &rt->wake_mu);
            }
        }
        pthread_mutex_unlock(&rt->wake_mu);
    }

    free(batch);
    free(csigs);
    free(fsigs);
    return NULL;
}

static void wake_worker(cddb_partition_rt_t *rt) {
    pthread_mutex_lock(&rt->wake_mu);
    pthread_cond_signal(&rt->wake_cv);
    pthread_mutex_unlock(&rt->wake_mu);
}

static bool push_part_msg(cddb_partition_rt_t *rt, part_msg_t msg) {
    dc_backoff_t bo;
    dc_backoff_init(&bo);
    for (int spin = 0; spin < 10000; spin++) {
        if (atomic_load_explicit(&rt->closed, memory_order_acquire)) {
            part_msg_drop(&msg);
            return false;
        }
        if (dc_bounded_queue_push(&rt->queue, &msg)) {
            wake_worker(rt);
            return true;
        }
        dc_backoff_snooze(&bo);
        if (spin > 64) sched_yield();
    }
    part_msg_drop(&msg);
    return false;
}

bool cddb_dispatcher_init(
    cddb_dispatcher_t *d, const char *base_path, bool use_std_fs, cddb_cache_config_t cfg) {
    if (!d || !base_path) return false;
    memset(d, 0, sizeof(*d));
    d->base_path = eng_strdup(base_path);
    d->fs = use_std_fs ? cddb_std_fs_new() : cddb_memory_fs_new();
    d->next_partition_id = 1u;
    d->cache_daemon_enabled = cfg.daemon_mode;
    if (!d->base_path || !d->fs || !cddb_cold_cache_init(&d->cold_cache, cfg)) {
        cddb_dispatcher_destroy(d);
        return false;
    }
    (void)d->fs->create_dir_all(d->fs, base_path);
    return true;
}

void cddb_dispatcher_destroy(cddb_dispatcher_t *d) {
    if (!d) return;
    for (size_t i = 0; i < d->num_partitions; i++) {
        cddb_partition_rt_t *rt = d->partitions[i];
        atomic_store_explicit(&rt->closed, true, memory_order_release);
        part_msg_t sm = { PMSG_SHUTDOWN, {0}, NULL };
        dc_backoff_t bo;
        dc_backoff_init(&bo);
        while (!dc_bounded_queue_push(&rt->queue, &sm)) {
            dc_backoff_snooze(&bo);
            sched_yield();
        }
        wake_worker(rt);
    }
    for (size_t i = 0; i < d->num_partitions; i++) {
        cddb_partition_rt_t *rt = d->partitions[i];
        if (rt->thread_started) pthread_join(rt->thread, NULL);
        part_rt_release(rt);
    }
    free(d->partitions);
    cddb_cold_cache_destroy(&d->cold_cache);
    cddb_fs_destroy(d->fs);
    free(d->base_path);
    memset(d, 0, sizeof(*d));
}

static cddb_partition_rt_t *find_partition(const cddb_dispatcher_t *d, const char *name) {
    for (size_t i = 0; i < d->num_partitions; i++) {
        if (strcmp(d->partitions[i]->name, name) == 0) return d->partitions[i];
    }
    return NULL;
}

bool cddb_dispatcher_register(
    cddb_dispatcher_t *d, const char *name, cddb_wal_mode_t wal_mode, uint32_t interval_ms,
    cddb_partition_writer_t *out_writer) {
    if (!d || !name || !out_writer) return false;
    cddb_partition_rt_t *existing = find_partition(d, name);
    if (existing) { out_writer->rt = existing; return true; }

    char *pdir = eng_join_path(d->base_path, name);
    if (!pdir || !d->fs->create_dir_all(d->fs, pdir)) { free(pdir); return false; }
    char *wpath = eng_join_path(pdir, "wal.log");
    uint32_t gint = 0u;
    cddb_wal_t *wal = NULL;
    if (wpath) {
        if (wal_mode == CDDB_WAL_NOOP) wal = cddb_wal_noop_new();
        else if (wal_mode == CDDB_WAL_ASYNC_GROUP_COMMIT && d->fs->is_std) {
            wal = cddb_wal_std_buffered_new(wpath, d->fs);
            gint = interval_ms;
        } else if (wal_mode == CDDB_WAL_SYNC && d->fs->is_std) {
            wal = cddb_wal_std_new(wpath, d->fs, CDDB_WAL_SYNC, 0u);
        } else {
            wal = cddb_wal_memory_new(wpath, d->fs);
        }
    }
    free(wpath);
    if (!wal) { free(pdir); return false; }

    cddb_partition_rt_t *rt = (cddb_partition_rt_t *)calloc(1u, sizeof(cddb_partition_rt_t));
    if (!rt) { cddb_wal_destroy(wal); free(pdir); return false; }
    atomic_init(&rt->refcnt, 1u);
    rt->name = eng_strdup(name);
    rt->partition_id = d->next_partition_id++;
    rt->wal = wal;
    rt->group_interval_ms = gint;
    rt->cold_cache = &d->cold_cache;
    rt->cooperative_cache = !d->cache_daemon_enabled;
    pthread_mutex_init(&rt->wake_mu, NULL);
    pthread_cond_init(&rt->wake_cv, NULL);

    if (!rt->name ||
        !cddb_table_init(&rt->table, CDDB_MAX_THREADS) ||
        !cddb_storage_open(&rt->storage, pdir, d->fs) ||
        !cddb_recover_into_table(&rt->storage, wal, &rt->table) ||
        !dc_bounded_queue_init(&rt->queue, CDDB_PARTITION_QUEUE_CAP, sizeof(part_msg_t), part_msg_drop)) {
        free(pdir);
        part_rt_release(rt);
        return false;
    }
    free(pdir);

    if (d->num_partitions == d->cap_partitions) {
        size_t ncap = d->cap_partitions ? d->cap_partitions * 2u : 4u;
        cddb_partition_rt_t **np = (cddb_partition_rt_t **)realloc(d->partitions, ncap * sizeof(cddb_partition_rt_t *));
        if (!np) { part_rt_release(rt); return false; }
        d->partitions = np;
        d->cap_partitions = ncap;
    }
    if (pthread_create(&rt->thread, NULL, partition_worker_main, rt) != 0) {
        part_rt_release(rt);
        return false;
    }
    rt->thread_started = true;
    d->partitions[d->num_partitions++] = rt;
    out_writer->rt = rt;
    return true;
}

bool cddb_writer_send(cddb_partition_writer_t w, const cddb_write_cmd_t *cmd) {
    if (!w.rt || !cmd) return false;
    part_msg_t msg = { PMSG_WRITE, {0}, NULL };
    if (!cddb_write_cmd_clone(&msg.cmd, cmd)) return false;
    return push_part_msg(w.rt, msg);
}

static cddb_signal_t *enqueue_sig(cddb_partition_rt_t *rt, pmsg_kind_t kind) {
    cddb_signal_t *sig = cddb_signal_new();
    if (!sig) return NULL;
    part_msg_t msg = { kind, {0}, cddb_signal_retain(sig) };
    if (!push_part_msg(rt, msg)) {
        cddb_signal_complete(sig, false, 0u, "Partition worker shut down");
        return sig;
    }
    atomic_thread_fence(memory_order_seq_cst);
    if (atomic_load_explicit(&rt->worker_exited, memory_order_seq_cst) && !cddb_signal_is_done(sig)) {
        cddb_signal_complete(sig, false, 0u, "Partition worker shut down");
    }
    return sig;
}

bool cddb_writer_flush(cddb_partition_writer_t w) {
    if (!w.rt) return false;
    cddb_signal_t *sig = enqueue_sig(w.rt, PMSG_FLUSH);
    if (!sig) return false;
    bool ok = cddb_signal_wait(sig, NULL);
    cddb_signal_release(sig);
    return ok;
}

bool cddb_writer_compact_sync(cddb_partition_writer_t w, size_t *out_live) {
    if (!w.rt) return false;
    cddb_signal_t *sig = enqueue_sig(w.rt, PMSG_COMPACT);
    if (!sig) return false;
    bool ok = cddb_signal_wait(sig, out_live);
    cddb_signal_release(sig);
    return ok;
}

cddb_signal_t *cddb_writer_flush_async(cddb_partition_writer_t w) {
    return w.rt ? enqueue_sig(w.rt, PMSG_FLUSH) : NULL;
}

cddb_signal_t *cddb_writer_commit_async(cddb_partition_writer_t w, const cddb_write_cmd_t *cmd) {
    if (!w.rt || !cmd) return NULL;
    if (!cddb_writer_send(w, cmd)) {
        cddb_signal_t *sig = cddb_signal_new();
        if (sig) cddb_signal_complete(sig, false, 0u, "Partition worker shut down");
        return sig;
    }
    return enqueue_sig(w.rt, PMSG_FLUSH);
}

cddb_signal_t *cddb_writer_compact_async(cddb_partition_writer_t w) {
    return w.rt ? enqueue_sig(w.rt, PMSG_COMPACT) : NULL;
}

void cddb_dispatcher_execute_batch(
    const cddb_dispatcher_t *d, const char *partition,
    const cddb_query_node_t *nodes, size_t count, cddb_query_cb cb, void *ctx) {
    cddb_partition_rt_t *rt = (d && partition) ? find_partition(d, partition) : NULL;
    if (!rt) return;
    dc_qsbr_participant_t part;
    if (!dc_qsbr_register(&rt->table.collector.domain, &part)) return;
    dc_qsbr_guard_t g = dc_qsbr_pin(&part);
    uint32_t *scratch = NULL;
    size_t scap = 0u;
    cddb_query_execute(&g, &rt->table, &scratch, &scap, nodes, count, cb, ctx);
    free(scratch);
    dc_qsbr_unpin(&g);
    dc_qsbr_unregister(&part);
}
