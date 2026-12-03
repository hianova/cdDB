#define _POSIX_C_SOURCE 200809L
#include "cddb.h"
#include <math.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define ASSERT_TRUE(cond) do { \
    if (!(cond)) { \
        fprintf(stderr, "ASSERT FAILED at %s:%d: %s\n", __FILE__, __LINE__, #cond); \
        exit(1); \
    } \
} while (0)

#define RUN_TEST(fn) do { \
    fn(); \
    printf("test %s ... ok\n", #fn); \
    passed++; \
} while (0)

static cddb_entity_t make_entity_int(uint64_t id, const char *k, uint32_t v) {
    cddb_entity_t e;
    cddb_entity_init(&e, id);
    ASSERT_TRUE(cddb_entity_set_int(&e, k, v));
    return e;
}

static uint32_t crc32_bit_ref(const uint8_t *p, size_t len) {
    uint32_t crc = 0xFFFFFFFFu;
    for (size_t i = 0; i < len; i++) {
        crc ^= (uint32_t)p[i];
        for (int b = 0; b < 8; b++) {
            uint32_t mask = (crc & 1u) ? 0xFFFFFFFFu : 0u;
            crc = (crc >> 1) ^ (0xEDB88320u & mask);
        }
    }
    return ~crc;
}

static void slice8_crc32_bit_exact_parity_across_lengths(void) {
    ASSERT_TRUE(cddb_crc32_ieee("123456789", 9u) == 0xCBF43926u);
    static const size_t lens[] = { 0, 1, 2, 3, 7, 8, 9, 13, 15, 31, 64, 137, 4096, 65541 };
    for (size_t li = 0; li < sizeof(lens) / sizeof(lens[0]); li++) {
        size_t n = lens[li];
        uint8_t *buf = n ? (uint8_t *)malloc(n) : NULL;
        for (size_t i = 0; i < n; i++) buf[i] = (uint8_t)(((i * 131u) ^ (i >> 3)) & 0xFFu);
        ASSERT_TRUE(cddb_crc32_ieee(buf, n) == crc32_bit_ref(buf, n));
        free(buf);
    }
}

typedef struct {
    int step;
    char got_name[32];
    bool got_deleted;
    char got_link[32];
    uint32_t got_range[8];
    size_t got_range_len;
    size_t got_count;
    uint64_t got_sum;
    uint32_t got_filter[64];
    size_t got_filter_len;
    size_t got_agg_count;
} q1_ctx_t;

static void q1_cb(const cddb_query_result_t *res, void *vctx) {
    q1_ctx_t *c = (q1_ctx_t *)vctx;
    switch (c->step++) {
    case 0:
        ASSERT_TRUE(res->kind == CDDB_RES_STR);
        snprintf(c->got_name, sizeof(c->got_name), "%s", res->str_val);
        break;
    case 1:
        c->got_deleted = (res->kind == CDDB_RES_NONE);
        break;
    case 2:
        ASSERT_TRUE(res->kind == CDDB_RES_STR);
        snprintf(c->got_link, sizeof(c->got_link), "%s", res->str_val);
        break;
    case 3:
        ASSERT_TRUE(res->kind == CDDB_RES_INT_LIST && res->list_len <= 8u);
        memcpy(c->got_range, res->int_list, res->list_len * sizeof(uint32_t));
        c->got_range_len = res->list_len;
        break;
    case 4:
        ASSERT_TRUE(res->kind == CDDB_RES_COUNT);
        c->got_count = res->count_val;
        break;
    case 5:
        ASSERT_TRUE(res->kind == CDDB_RES_INT_SUM);
        c->got_sum = res->sum_val;
        break;
    case 6:
        ASSERT_TRUE(res->kind == CDDB_RES_INT_LIST && res->list_len <= 64u);
        memcpy(c->got_filter, res->int_list, res->list_len * sizeof(uint32_t));
        c->got_filter_len = res->list_len;
        break;
    case 7:
        ASSERT_TRUE(res->kind == CDDB_RES_COUNT);
        c->got_agg_count = res->count_val;
        break;
    default:
        ASSERT_TRUE(0);
    }
}

static void embedded_table_dod_neon_and_query_batch(void) {
    cddb_fs_t *fs = cddb_memory_fs_new();
    cddb_embedded_db_t db;
    ASSERT_TRUE(cddb_embedded_open_memory(&db, "mem_db", fs, true));

    const size_t n = 513u;
    cddb_entity_t *batch = (cddb_entity_t *)calloc(n, sizeof(cddb_entity_t));
    ASSERT_TRUE(batch != NULL);
    for (size_t id = 1u; id <= n; id++) {
        char nm[32];
        uint8_t tag[4] = { (uint8_t)(id & 0xFFu), (uint8_t)(id & 0xFFu), (uint8_t)(id & 0xFFu), (uint8_t)(id & 0xFFu) };
        snprintf(nm, sizeof(nm), "user_%zu", id);
        cddb_entity_init(&batch[id - 1u], id);
        ASSERT_TRUE(cddb_entity_set_str(&batch[id - 1u], "name", nm));
        ASSERT_TRUE(cddb_entity_set_int(&batch[id - 1u], "score", (uint32_t)((id * 3u) % 200u)));
        if (id > 1u) ASSERT_TRUE(cddb_entity_set_int(&batch[id - 1u], "friend", (uint32_t)(id - 1u)));
        ASSERT_TRUE(cddb_entity_set_blob(&batch[id - 1u], "tag", tag, 4u));
    }
    cddb_write_cmd_t bcmd = cddb_cmd_batch_insert(batch, n);
    ASSERT_TRUE(cddb_embedded_apply_batch(&db, &bcmd, 1u));
    cddb_write_cmd_destroy(&bcmd);
    for (size_t i = 0; i < n; i++) cddb_entity_destroy(&batch[i]);
    free(batch);

    ASSERT_TRUE(cddb_embedded_delete(&db, 2u));
    ASSERT_TRUE(cddb_embedded_delete(&db, 19u));

    cddb_query_node_t nodes[8] = {
        { CDDB_Q_GET, 5u, 0u, "name", NULL, DC_CMP_GT, 0u, CDDB_AGG_SUM },
        { CDDB_Q_GET, 2u, 0u, "score", NULL, DC_CMP_GT, 0u, CDDB_AGG_SUM },
        { CDDB_Q_LINK, 5u, 0u, "friend", "name", DC_CMP_GT, 0u, CDDB_AGG_SUM },
        { CDDB_Q_RANGE, 1u, 4u, "score", NULL, DC_CMP_GT, 0u, CDDB_AGG_SUM },
        { CDDB_Q_COUNT_CMP, 0u, 0u, "score", NULL, DC_CMP_GT, 100u, CDDB_AGG_SUM },
        { CDDB_Q_SUM_CMP, 0u, 0u, "score", NULL, DC_CMP_GT, 100u, CDDB_AGG_SUM },
        { CDDB_Q_FILTER_CMP, 0u, 0u, "score", NULL, DC_CMP_GT, 180u, CDDB_AGG_SUM },
        { CDDB_Q_AGGREGATE, 0u, 0u, "score", NULL, DC_CMP_GT, 0u, CDDB_AGG_COUNT }
    };
    q1_ctx_t ctx = {0};
    cddb_embedded_execute_batch(&db, nodes, 8u, q1_cb, &ctx);
    ASSERT_TRUE(strcmp(ctx.got_name, "user_5") == 0);
    ASSERT_TRUE(ctx.got_deleted);
    ASSERT_TRUE(strcmp(ctx.got_link, "user_4") == 0);
    ASSERT_TRUE(ctx.got_range_len == 3u && ctx.got_range[0] == 3u && ctx.got_range[1] == 9u && ctx.got_range[2] == 12u);
    ASSERT_TRUE(ctx.got_agg_count == n - 2u);

    dc_qsbr_participant_t part;
    ASSERT_TRUE(dc_qsbr_register(&db.table.collector.domain, &part));
    dc_qsbr_guard_t g = dc_qsbr_pin(&part);
    const cddb_table_snap_t *snap = cddb_table_load_snap(&db.table, &g);
    const cddb_col_t *col = cddb_snap_find_col(snap, CDDB_COL_U32, "score", &g);
    size_t exp_cnt = 0u; uint64_t exp_sum = 0ULL;
    uint32_t exp_flt[64]; size_t exp_flen = 0u;
    for (size_t pi = 0; pi < col->num_pages; pi++) {
        const cddb_page_t *p = col->pages[pi];
        exp_cnt += (size_t)dc_simd_cmp_u32(p->data.u32, p->len, p->valid, p->valid_len, DC_CMP_GT, 100u, 0, NULL, 0u, true);
        exp_sum += dc_simd_cmp_u32(p->data.u32, p->len, p->valid, p->valid_len, DC_CMP_GT, 100u, 1, NULL, 0u, true);
        exp_flen += (size_t)dc_simd_cmp_u32(p->data.u32, p->len, p->valid, p->valid_len, DC_CMP_GT, 180u, 2, exp_flt + exp_flen, 64u - exp_flen, true);
    }
    dc_qsbr_unpin(&g);
    dc_qsbr_unregister(&part);
    ASSERT_TRUE(ctx.got_count == exp_cnt && ctx.got_sum == exp_sum);
    ASSERT_TRUE(ctx.got_filter_len == exp_flen && memcmp(ctx.got_filter, exp_flt, exp_flen * sizeof(uint32_t)) == 0);

    cddb_embedded_destroy(&db);
    cddb_fs_destroy(fs);
}

static void crc32_wal_and_storage_recovery_truncated_tail(void) {
    cddb_buf_t raw, p1, p2;
    cddb_buf_init(&raw); cddb_buf_init(&p1); cddb_buf_init(&p2);
    cddb_entity_t e1 = make_entity_int(10u, "hp", 100u), e2 = make_entity_int(20u, "hp", 200u);
    cddb_write_cmd_t c1 = cddb_cmd_insert(&e1), c2 = cddb_cmd_insert(&e2);
    ASSERT_TRUE(cddb_write_cmd_encode(&c1, &p1) && cddb_write_cmd_encode(&c2, &p2));
    ASSERT_TRUE(cddb_encode_frame(p1.data, p1.len, &raw) && cddb_encode_frame(p2.data, p2.len, &raw));
    static const uint8_t torn[11] = { 'C', 'D', 'D', 'B', 99, 0, 0, 0, 1, 2, 3 };
    ASSERT_TRUE(cddb_buf_push_bytes(&raw, torn, sizeof(torn)));
    cddb_slice_t *frames = NULL;
    size_t valid_end = 0u;
    size_t nf = cddb_decode_frames(raw.data, raw.len, &frames, &valid_end);
    ASSERT_TRUE(nf == 2u && valid_end < raw.len);
    ASSERT_TRUE(cddb_crc32_ieee(frames[0].ptr, frames[0].len) == cddb_crc32_ieee(p1.data, p1.len));
    free(frames);
    cddb_write_cmd_destroy(&c1); cddb_write_cmd_destroy(&c2);
    cddb_entity_destroy(&e1); cddb_entity_destroy(&e2);
    cddb_buf_destroy(&p1); cddb_buf_destroy(&p2); cddb_buf_destroy(&raw);

    cddb_fs_t *fs = cddb_memory_fs_new();
    cddb_storage_t st;
    ASSERT_TRUE(cddb_storage_open(&st, "crash_dir", fs));
    cddb_entity_t s1 = make_entity_int(1u, "v", 11u), s2 = make_entity_int(2u, "v", 22u);
    cddb_write_cmd_t sc[2] = { cddb_cmd_insert(&s1), cddb_cmd_insert(&s2) };
    ASSERT_TRUE(cddb_storage_append_batch(&st, sc, 2u));
    cddb_write_cmd_destroy(&sc[0]); cddb_write_cmd_destroy(&sc[1]);
    cddb_entity_destroy(&s1); cddb_entity_destroy(&s2);
    cddb_storage_destroy(&st);

    ASSERT_TRUE(fs->append_all(fs, "crash_dir/entities.bin", "CORRUPT_TAIL", 12u, NULL));
    ASSERT_TRUE(cddb_storage_open(&st, "crash_dir", fs));
    ASSERT_TRUE(cddb_storage_live_count(&st) == 2u);
    cddb_entity_t rec;
    ASSERT_TRUE(cddb_storage_read_entity(&st, 2u, &rec));
    ASSERT_TRUE(*cddb_entity_get_int(&rec, "v") == 22u);
    cddb_entity_destroy(&rec);
    cddb_storage_destroy(&st);

    cddb_wal_t *wal = cddb_wal_memory_new("crash_dir/wal.log", fs);
    cddb_write_cmd_t *wcmds = NULL; size_t nw = 0u;
    ASSERT_TRUE(cddb_wal_replay(wal, &wcmds, &nw) && nw == 0u);
    cddb_wal_destroy(wal);
    cddb_fs_destroy(fs);
}

static void score_extract_cb(const cddb_entity_t *e, void *ctx) {
    const uint32_t *v = cddb_entity_get_int(e, "score");
    *(uint32_t *)ctx = v ? *v : 0u;
}

static void embedded_db_cold_eviction_and_dualcache_promotion(void) {
    cddb_fs_t *fs = cddb_memory_fs_new();
    cddb_embedded_db_t db;
    ASSERT_TRUE(cddb_embedded_open_memory(&db, "tiered_mem", fs, true));
    for (uint64_t id = 1u; id <= 8u; id++) {
        cddb_entity_t e;
        char nm[32];
        snprintf(nm, sizeof(nm), "hero_%llu", (unsigned long long)id);
        cddb_entity_init(&e, id);
        ASSERT_TRUE(cddb_entity_set_int(&e, "score", (uint32_t)(id * 100u)));
        ASSERT_TRUE(cddb_entity_set_str(&e, "name", nm));
        ASSERT_TRUE(cddb_embedded_insert_entity(&db, &e));
        cddb_entity_destroy(&e);
    }
    bool was_p = false;
    ASSERT_TRUE(cddb_embedded_evict_cold(&db, 5u, &was_p) && was_p);
    uint32_t tmpv = 0u;
    ASSERT_TRUE(!cddb_embedded_get_int(&db, 5u, "score", &tmpv));

    dc_tls_handle_t *ch = cddb_cold_cache_register(&db.cold_cache);
    ASSERT_TRUE(ch != NULL);
    cddb_entity_arc_t *e1 = cddb_embedded_get_entity_tiered(&db, 5u, ch);
    ASSERT_TRUE(e1 && *cddb_entity_get_int(&e1->entity, "score") == 500u);
    cddb_entity_arc_release(e1);
    dc_tls_handle_flush_stats(ch);
    uint64_t misses_before = dc_cache_stats(&db.cold_cache.inner).misses;
    ASSERT_TRUE(misses_before >= 1ULL);

    for (int i = 0; i < 8; i++) {
        cddb_entity_arc_t *c = cddb_embedded_get_entity_tiered(&db, 5u, ch);
        ASSERT_TRUE(c && strcmp(cddb_entity_get_str(&c->entity, "name"), "hero_5") == 0);
        cddb_entity_arc_release(c);
    }
    uint32_t got_score = 0u;
    ASSERT_TRUE(cddb_embedded_get_entity_tiered_with(&db, 5u, ch, score_extract_cb, &got_score) && got_score == 500u);
    dc_tls_handle_flush_stats(ch);
    dc_cache_stats_t stats = dc_cache_stats(&db.cold_cache.inner);
    ASSERT_TRUE(dc_stats_total_hits(&stats) >= 9ULL && stats.misses == misses_before);
    cddb_cold_cache_unregister(ch);
    cddb_embedded_destroy(&db);
    cddb_fs_destroy(fs);
}

typedef struct {
    pthread_mutex_t mu;
    pthread_cond_t cv;
    unsigned count;
    unsigned target;
} test_barrier_t;

static void test_barrier_init(test_barrier_t *b, unsigned n) {
    pthread_mutex_init(&b->mu, NULL);
    pthread_cond_init(&b->cv, NULL);
    b->count = 0u;
    b->target = n;
}

static void test_barrier_wait(test_barrier_t *b) {
    pthread_mutex_lock(&b->mu);
    b->count++;
    if (b->count >= b->target) pthread_cond_broadcast(&b->cv);
    else while (b->count < b->target) pthread_cond_wait(&b->cv, &b->mu);
    pthread_mutex_unlock(&b->mu);
}

static void test_barrier_destroy(test_barrier_t *b) {
    pthread_cond_destroy(&b->cv);
    pthread_mutex_destroy(&b->mu);
}

typedef struct {
    cddb_dispatcher_t *db;
    cddb_partition_writer_t tx;
    test_barrier_t *bar;
    size_t count;
} disp_thr_ctx_t;

static void *disp_writer_fn(void *arg) {
    disp_thr_ctx_t *c = (disp_thr_ctx_t *)arg;
    test_barrier_wait(c->bar);
    for (size_t s = 1u; s <= 50u; s++) {
        cddb_entity_t e = make_entity_int((uint64_t)(c->count + s), "xp", 999u);
        cddb_write_cmd_t cmd = cddb_cmd_insert(&e);
        ASSERT_TRUE(cddb_writer_send(c->tx, &cmd));
        cddb_write_cmd_destroy(&cmd);
        cddb_entity_destroy(&e);
    }
    ASSERT_TRUE(cddb_writer_flush(c->tx));
    return NULL;
}

static void disp_reader_cb(const cddb_query_result_t *res, void *ctx) {
    if (res->kind == CDDB_RES_INT) *(uint32_t *)ctx = res->int_val;
}

static void *disp_reader_fn(void *arg) {
    disp_thr_ctx_t *c = (disp_thr_ctx_t *)arg;
    test_barrier_wait(c->bar);
    for (size_t q = 0u; q < 150u; q++) {
        uint64_t eid = (uint64_t)((q % c->count) + 1u);
        uint32_t got = 0u;
        cddb_query_node_t nodes[2] = {
            { CDDB_Q_GET, eid, 0u, "xp", NULL, DC_CMP_GT, 0u, CDDB_AGG_SUM },
            { CDDB_Q_COUNT_CMP, 0u, 0u, "xp", NULL, DC_CMP_GT, 25u, CDDB_AGG_SUM }
        };
        cddb_dispatcher_execute_batch(c->db, "users", nodes, 2u, disp_reader_cb, &got);
        ASSERT_TRUE(got == (uint32_t)(eid * 5u));
    }
    return NULL;
}

static void dispatcher_multi_partition_concurrent_readers_writers(void) {
    cddb_dispatcher_t db;
    ASSERT_TRUE(cddb_dispatcher_init(&db, "mem_cluster", false, (cddb_cache_config_t){ false }));
    cddb_partition_writer_t utx, otx;
    ASSERT_TRUE(cddb_dispatcher_register(&db, "users", CDDB_WAL_SYNC, 0u, &utx));
    ASSERT_TRUE(cddb_dispatcher_register(&db, "orders", CDDB_WAL_SYNC, 0u, &otx));
    const size_t count = 200u;
    for (size_t id = 1u; id <= count; id++) {
        cddb_entity_t ue = make_entity_int(id, "xp", (uint32_t)(id * 5u));
        cddb_entity_t oe = make_entity_int(id, "amt", (uint32_t)(id * 10u));
        cddb_write_cmd_t uc = cddb_cmd_insert(&ue), oc = cddb_cmd_insert(&oe);
        ASSERT_TRUE(cddb_writer_send(utx, &uc) && cddb_writer_send(otx, &oc));
        cddb_write_cmd_destroy(&uc); cddb_write_cmd_destroy(&oc);
        cddb_entity_destroy(&ue); cddb_entity_destroy(&oe);
    }
    ASSERT_TRUE(cddb_writer_flush(utx) && cddb_writer_flush(otx));

    test_barrier_t bar;
    test_barrier_init(&bar, 5u);
    disp_thr_ctx_t ctx = { &db, utx, &bar, count };
    pthread_t wt, rts[4];
    ASSERT_TRUE(pthread_create(&wt, NULL, disp_writer_fn, &ctx) == 0);
    for (int i = 0; i < 4; i++) ASSERT_TRUE(pthread_create(&rts[i], NULL, disp_reader_fn, &ctx) == 0);
    pthread_join(wt, NULL);
    for (int i = 0; i < 4; i++) pthread_join(rts[i], NULL);
    test_barrier_destroy(&bar);

    ASSERT_TRUE(db.num_partitions == 2u);
    cddb_dispatcher_destroy(&db);
}

static void paged_column_cow_shares_untouched_pages(void) {
    cddb_col_t col;
    cddb_col_init(&col, CDDB_COL_U32);
    ASSERT_TRUE(cddb_col_set_u32(&col, 0u, 10u));
    ASSERT_TRUE(cddb_col_set_u32(&col, CDDB_PAGE_ROWS, 20u));
    ASSERT_TRUE(col.num_pages == 2u);

    cddb_col_t cloned;
    ASSERT_TRUE(cddb_col_clone(&cloned, &col));
    const cddb_page_t *p0_before = cloned.pages[0];
    const cddb_page_t *p1_before = cloned.pages[1];

    ASSERT_TRUE(cddb_col_set_u32(&cloned, CDDB_PAGE_ROWS + 5u, 99u));
    ASSERT_TRUE(cloned.pages[0] == p0_before);
    ASSERT_TRUE(cloned.pages[1] != p1_before);
    ASSERT_TRUE(*cddb_col_get_u32(&cloned, 0u) == 10u);
    ASSERT_TRUE(*cddb_col_get_u32(&cloned, CDDB_PAGE_ROWS + 5u) == 99u);
    cddb_col_destroy(&cloned);
    cddb_col_destroy(&col);
}

static void wal_crash_recovery_backfills_storage_for_cold_evict(void) {
    cddb_fs_t *fs = cddb_memory_fs_new();
    cddb_wal_t *wal = cddb_wal_memory_new("crash_backfill/wal.log", fs);
    cddb_entity_t e1 = make_entity_int(77u, "hp", 770u), e2 = make_entity_int(88u, "hp", 880u);
    cddb_write_cmd_t cmds[2] = { cddb_cmd_insert(&e1), cddb_cmd_insert(&e2) };
    ASSERT_TRUE(cddb_wal_append(wal, cmds, 2u));
    cddb_write_cmd_destroy(&cmds[0]); cddb_write_cmd_destroy(&cmds[1]);
    cddb_entity_destroy(&e1); cddb_entity_destroy(&e2);
    cddb_wal_destroy(wal);

    cddb_embedded_db_t db;
    ASSERT_TRUE(cddb_embedded_open_memory(&db, "crash_backfill", fs, true));
    uint32_t v = 0u;
    ASSERT_TRUE(cddb_embedded_get_int(&db, 77u, "hp", &v) && v == 770u);
    ASSERT_TRUE(cddb_embedded_get_int(&db, 88u, "hp", &v) && v == 880u);
    bool was_p = false;
    ASSERT_TRUE(cddb_embedded_evict_cold(&db, 77u, &was_p) && was_p);
    ASSERT_TRUE(!cddb_embedded_get_int(&db, 77u, "hp", &v));
    cddb_entity_t disk;
    ASSERT_TRUE(cddb_embedded_get_entity(&db, 77u, &disk));
    ASSERT_TRUE(*cddb_entity_get_int(&disk, "hp") == 770u);
    cddb_entity_destroy(&disk);
    cddb_embedded_destroy(&db);
    cddb_fs_destroy(fs);
}

static void dispatcher_async_futures_commit_flush_compact_and_shutdown(void) {
    cddb_dispatcher_t db;
    ASSERT_TRUE(cddb_dispatcher_init(&db, "async_mem", false, (cddb_cache_config_t){ false }));
    cddb_partition_writer_t tx;
    ASSERT_TRUE(cddb_dispatcher_register(&db, "events", CDDB_WAL_SYNC, 0u, &tx));

    cddb_signal_t *sf = cddb_writer_flush_async(tx);
    ASSERT_TRUE(cddb_signal_wait(sf, NULL));
    cddb_signal_release(sf);

    for (uint64_t step = 1u; step <= 80u; step++) {
        cddb_entity_t e = make_entity_int(step, "seq", (uint32_t)(step * 10u));
        cddb_write_cmd_t cmd = cddb_cmd_insert(&e);
        cddb_signal_t *sc = cddb_writer_commit_async(tx, &cmd);
        ASSERT_TRUE(cddb_signal_wait(sc, NULL));
        cddb_signal_release(sc);
        cddb_write_cmd_destroy(&cmd);
        cddb_entity_destroy(&e);
    }
    cddb_signal_t *scmp = cddb_writer_compact_async(tx);
    size_t live = 0u;
    ASSERT_TRUE(cddb_signal_wait(scmp, &live) && live == 80u);
    cddb_signal_release(scmp);

    uint32_t seq_n = 0u;
    cddb_query_node_t q = { CDDB_Q_GET, 80u, 0u, "seq", NULL, DC_CMP_GT, 0u, CDDB_AGG_SUM };
    cddb_dispatcher_execute_batch(&db, "events", &q, 1u, disp_reader_cb, &seq_n);
    ASSERT_TRUE(seq_n == 800u);
    cddb_dispatcher_destroy(&db);
}

static void multipage_cmp_and_dict_column_neon(void) {
    const size_t rows = 9000u;
    cddb_col_t col;
    ASSERT_TRUE(cddb_col_init_with_capacity(&col, CDDB_COL_U32, rows));
    for (size_t i = 0; i < rows; i++) ASSERT_TRUE(cddb_col_set_u32(&col, i, (uint32_t)((i * 7u) % 100u)));
    ASSERT_TRUE(cddb_col_clear_slot(&col, 10u));
    ASSERT_TRUE(cddb_col_clear_slot(&col, 4500u));

    static const dc_cmp_op_t ops[5] = { DC_CMP_GT, DC_CMP_GE, DC_CMP_LT, DC_CMP_LE, DC_CMP_EQ };
    uint32_t *out = NULL; size_t cap = 0u;
    for (int oi = 0; oi < 5; oi++) {
        dc_cmp_op_t op = ops[oi];
        const uint32_t thresh = 42u;
        size_t exp_cnt = 0u; uint64_t exp_sum = 0ULL;
        for (size_t i = 0; i < rows; i++) {
            const uint32_t *v = cddb_col_get_u32(&col, i);
            if (v && dc_cmp_eval_u32(op, *v, thresh)) { exp_cnt++; exp_sum += *v; }
        }
        ASSERT_TRUE(cddb_col_count_cmp(&col, op, thresh) == exp_cnt);
        ASSERT_TRUE(cddb_col_sum_cmp(&col, op, thresh) == exp_sum);
        size_t w = cddb_col_filter_cmp(&col, op, thresh, &out, &cap);
        ASSERT_TRUE(w == exp_cnt);
    }
    free(out);
    cddb_col_destroy(&col);

    cddb_dict_col_t dc;
    cddb_dict_col_init(&dc, rows, 4u);
    static const char *terms[4] = { "quantum", "compiler", "cache", "causal" };
    for (size_t i = 0; i < rows; i++) ASSERT_TRUE(cddb_dict_col_push(&dc, terms[i % 4u]));
    ASSERT_TRUE(cddb_dict_col_clear_slot(&dc, 3u));
    ASSERT_TRUE(cddb_dict_col_get(&dc, 3u) == NULL);
    ASSERT_TRUE(strcmp(cddb_dict_col_get(&dc, 4u), "quantum") == 0);
    ASSERT_TRUE(cddb_dict_col_count_eq(&dc, "causal") == (rows / 4u - 1u));
    uint32_t *hits = NULL; size_t hcap = 0u;
    size_t nh = cddb_dict_col_filter_eq(&dc, "cache", &hits, &hcap);
    ASSERT_TRUE(nh == rows / 4u && hits[0] == 2u);
    free(hits);
    cddb_dict_col_destroy(&dc);
}

static void columnar_snapshot_projection_and_table_restore(void) {
    cddb_fs_t *fs = cddb_memory_fs_new();
    cddb_embedded_db_t db;
    ASSERT_TRUE(cddb_embedded_open_memory(&db, "snap_src", fs, false));
    cddb_entity_t e1 = make_entity_int(10u, "ts", 202401u), e2 = make_entity_int(20u, "ts", 202506u), e3 = make_entity_int(30u, "ts", 202611u);
    ASSERT_TRUE(cddb_embedded_insert_entity(&db, &e1) && cddb_embedded_insert_entity(&db, &e2) && cddb_embedded_insert_entity(&db, &e3));
    cddb_entity_destroy(&e1); cddb_entity_destroy(&e2); cddb_entity_destroy(&e3);

    cddb_dict_col_t dict;
    cddb_dict_col_init(&dict, 3u, 2u);
    ASSERT_TRUE(cddb_dict_col_push(&dict, "wormhole") && cddb_dict_col_push(&dict, "fractal") && cddb_dict_col_push(&dict, "wormhole"));
    cddb_col_t ts;
    cddb_col_init(&ts, CDDB_COL_U32);
    ASSERT_TRUE(cddb_col_push_u32(&ts, 202401u) && cddb_col_push_u32(&ts, 202506u) && cddb_col_push_u32(&ts, 202611u));

    cddb_snapshot_writer_t w;
    cddb_snapshot_writer_init(&w);
    ASSERT_TRUE(cddb_snapshot_writer_add_table(&w, &db.table));
    ASSERT_TRUE(cddb_snapshot_writer_add_dict(&w, "term_dict", &dict));
    ASSERT_TRUE(cddb_snapshot_writer_add_u32(&w, "event_ts", &ts));
    ASSERT_TRUE(cddb_snapshot_writer_write_to(&w, fs, "snapshots/radar.cdcs"));
    cddb_snapshot_writer_destroy(&w);
    cddb_dict_col_destroy(&dict);
    cddb_col_destroy(&ts);

    cddb_col_t lts;
    ASSERT_TRUE(cddb_snapshot_load_u32_column(fs, "snapshots/radar.cdcs", "event_ts", &lts));
    ASSERT_TRUE(cddb_col_count_cmp(&lts, DC_CMP_LE, 202506u) == 2u);
    cddb_col_destroy(&lts);

    cddb_dict_col_t ldict;
    ASSERT_TRUE(cddb_snapshot_load_dict_column(fs, "snapshots/radar.cdcs", "term_dict", &ldict));
    ASSERT_TRUE(cddb_dict_col_count_eq(&ldict, "wormhole") == 2u);
    cddb_dict_col_destroy(&ldict);

    cddb_table_t restored;
    ASSERT_TRUE(cddb_table_init(&restored, 16u));
    size_t live = 0u;
    ASSERT_TRUE(cddb_snapshot_load_into_table(fs, "snapshots/radar.cdcs", &restored, &live) && live == 3u);
    cddb_entity_t chk;
    ASSERT_TRUE(cddb_table_snapshot_entity(&restored, 20u, &chk));
    ASSERT_TRUE(*cddb_entity_get_int(&chk, "ts") == 202506u);
    cddb_entity_destroy(&chk);
    cddb_table_destroy(&restored);
    cddb_embedded_destroy(&db);
    cddb_fs_destroy(fs);
}

typedef struct {
    int step;
    char s0[64];
    size_t cnt1;
    uint64_t sum2;
    size_t rows3;
    uint32_t min4;
} dsl_ctx_t;

static void dsl_cb(const cddb_query_result_t *res, void *vctx) {
    dsl_ctx_t *c = (dsl_ctx_t *)vctx;
    switch (c->step++) {
    case 0: ASSERT_TRUE(res->kind == CDDB_RES_STR); snprintf(c->s0, sizeof(c->s0), "%s", res->str_val); break;
    case 1: ASSERT_TRUE(res->kind == CDDB_RES_COUNT); c->cnt1 = res->count_val; break;
    case 2: ASSERT_TRUE(res->kind == CDDB_RES_INT_SUM); c->sum2 = res->sum_val; break;
    case 3: ASSERT_TRUE(res->kind == CDDB_RES_INT_LIST); c->rows3 = res->list_len; break;
    case 4: ASSERT_TRUE(res->kind == CDDB_RES_INT_MIN); c->min4 = res->int_val; break;
    default: ASSERT_TRUE(0);
    }
}

static void schema_macro_query_macro_and_text_dsl(void) {
    cddb_fs_t *fs = cddb_memory_fs_new();
    cddb_embedded_db_t db;
    ASSERT_TRUE(cddb_embedded_open_memory(&db, "dsl_mem", fs, false));
    static const struct { uint64_t id; uint32_t ts; const char *title; } papers[3] = {
        { 1u, 202401u, "Fracton Dipoles" },
        { 2u, 202506u, "Causal Wormholes" },
        { 3u, 202611u, "Zero-Async Tier" }
    };
    for (int i = 0; i < 3; i++) {
        cddb_entity_t e;
        cddb_entity_init(&e, papers[i].id);
        ASSERT_TRUE(cddb_entity_set_int(&e, "event_ts", papers[i].ts));
        ASSERT_TRUE(cddb_entity_set_str(&e, "title", papers[i].title));
        ASSERT_TRUE(cddb_embedded_insert_entity(&db, &e));
        cddb_entity_destroy(&e);
    }
    const char *dsl =
        "# Strict causal cut & title lookup\n"
        "GET 2.title\n"
        "COUNT event_ts <= 202506; SUM event_ts == 202401\n"
        "FILTER event_ts >= 202506\n"
        "AGG event_ts MIN\n";
    dsl_ctx_t ctx = {0};
    cddb_parse_error_t err;
    ASSERT_TRUE(cddb_embedded_query(&db, dsl, dsl_cb, &ctx, &err));
    ASSERT_TRUE(strcmp(ctx.s0, "Causal Wormholes") == 0);
    ASSERT_TRUE(ctx.cnt1 == 2u && ctx.sum2 == 202401ULL && ctx.rows3 == 2u && ctx.min4 == 202401u);

    cddb_parsed_query_t bad;
    ASSERT_TRUE(!cddb_parse_query("GET 1.title\nFROBULATE x", &bad, &err));
    ASSERT_TRUE(err.line == 2u && strcmp(err.message, "unknown query command") == 0);

    cddb_embedded_destroy(&db);
    cddb_fs_destroy(fs);
}

typedef struct {
    int step;
    uint64_t vals[8];
} v5_rh_ctx_t;

static void v5_rh_cb(const cddb_query_result_t *res, void *vctx) {
    v5_rh_ctx_t *c = (v5_rh_ctx_t *)vctx;
    ASSERT_TRUE(c->step < 8);
    if (res->kind == CDDB_RES_INT) c->vals[c->step++] = res->int_val;
    else if (res->kind == CDDB_RES_COUNT) c->vals[c->step++] = res->count_val;
    else if (res->kind == CDDB_RES_INT_SUM) c->vals[c->step++] = res->sum_val;
    else if (res->kind == CDDB_RES_INT_MIN || res->kind == CDDB_RES_INT_MAX) c->vals[c->step++] = res->int_val;
    else if (res->kind == CDDB_RES_INT_AVG) c->vals[c->step++] = (uint64_t)llround(res->avg_val);
    else ASSERT_TRUE(0);
}

static void str_len_cb(const char *s, void *ctx) { *(size_t *)ctx = strlen(s); }

static void v5_read_handle_aggregates_and_sharded_cow_directory(void) {
    cddb_fs_t *fs = cddb_memory_fs_new();
    cddb_embedded_db_t db;
    ASSERT_TRUE(cddb_embedded_open_memory(&db, "v5_cow_mem", fs, true));
    const size_t rows = 5000u;
    cddb_entity_t *batch = (cddb_entity_t *)calloc(rows, sizeof(cddb_entity_t));
    for (size_t i = 0; i < rows; i++) {
        char t[16];
        snprintf(t, sizeof(t), "t%zu", i % 17u);
        cddb_entity_init(&batch[i], i);
        ASSERT_TRUE(cddb_entity_set_int(&batch[i], "score", (uint32_t)((i * 13u + 7u) % 1000u)));
        ASSERT_TRUE(cddb_entity_set_str(&batch[i], "tag", t));
    }
    cddb_write_cmd_t bc = cddb_cmd_batch_insert(batch, rows);
    ASSERT_TRUE(cddb_embedded_apply_batch(&db, &bc, 1u));
    cddb_write_cmd_destroy(&bc);
    for (size_t i = 0; i < rows; i++) cddb_entity_destroy(&batch[i]);
    free(batch);

    for (size_t i = 0; i < rows; i += 10u) {
        cddb_entity_t e = make_entity_int(i, "score", 999u);
        ASSERT_TRUE(cddb_embedded_insert_entity(&db, &e));
        cddb_entity_destroy(&e);
    }
    ASSERT_TRUE(cddb_embedded_delete(&db, 5u) && cddb_embedded_delete(&db, 4100u));
    cddb_entity_t ex = make_entity_int(rows + 100u, "score", 1234u);
    ASSERT_TRUE(cddb_embedded_insert_entity(&db, &ex));
    cddb_entity_destroy(&ex);

    cddb_read_handle_t rh;
    ASSERT_TRUE(cddb_read_handle_init(&rh, &db));
    uint32_t v = 0u; size_t slen = 0u;
    ASSERT_TRUE(cddb_read_handle_get_int(&rh, 0u, "score", &v) && v == 999u);
    ASSERT_TRUE(!cddb_read_handle_get_int(&rh, 5u, "score", &v));
    ASSERT_TRUE(cddb_read_handle_get_int(&rh, rows + 100u, "score", &v) && v == 1234u);
    ASSERT_TRUE(cddb_read_handle_get_str(&rh, 1u, "tag", str_len_cb, &slen) && slen == 2u);

    cddb_query_node_t nodes[8] = {
        { CDDB_Q_GET, 0u, 0u, "score", NULL, DC_CMP_GT, 0u, CDDB_AGG_SUM },
        { CDDB_Q_GET, 1u, 0u, "score", NULL, DC_CMP_GT, 0u, CDDB_AGG_SUM },
        { CDDB_Q_GET, rows + 100u, 0u, "score", NULL, DC_CMP_GT, 0u, CDDB_AGG_SUM },
        { CDDB_Q_AGGREGATE, 0u, 0u, "score", NULL, DC_CMP_GT, 0u, CDDB_AGG_COUNT },
        { CDDB_Q_AGGREGATE, 0u, 0u, "score", NULL, DC_CMP_GT, 0u, CDDB_AGG_SUM },
        { CDDB_Q_AGGREGATE, 0u, 0u, "score", NULL, DC_CMP_GT, 0u, CDDB_AGG_MIN },
        { CDDB_Q_AGGREGATE, 0u, 0u, "score", NULL, DC_CMP_GT, 0u, CDDB_AGG_MAX },
        { CDDB_Q_AGGREGATE, 0u, 0u, "score", NULL, DC_CMP_GT, 0u, CDDB_AGG_AVG }
    };
    v5_rh_ctx_t ctx = {0};
    cddb_read_handle_execute_batch(&rh, nodes, 8u, v5_rh_cb, &ctx);
    ASSERT_TRUE(ctx.vals[0] == 999ULL && ctx.vals[1] == 20ULL && ctx.vals[2] == 1234ULL && ctx.vals[3] == rows - 1u);
    cddb_read_handle_destroy(&rh);
    cddb_embedded_destroy(&db);
    cddb_fs_destroy(fs);
}

static void make_tmp_dir(char *buf, size_t cap, const char *tag) {
    snprintf(buf, cap, "/tmp/cddb_c17_%s_%ld", tag, (long)getpid());
    char cmd[256];
    snprintf(cmd, sizeof(cmd), "rm -rf %s", buf);
    (void)system(cmd);
}

static void rm_tmp_dir(const char *dir) {
    char cmd[256];
    snprintf(cmd, sizeof(cmd), "rm -rf %s", dir);
    (void)system(cmd);
}

static void std_embedded_db_wal_sync_reopen_and_compact(void) {
    char dir[128];
    make_tmp_dir(dir, sizeof(dir), "embedded");
    {
        cddb_embedded_db_t db;
        ASSERT_TRUE(cddb_embedded_open(&db, dir, CDDB_WAL_SYNC, 0u));
        for (uint64_t id = 1u; id <= 20u; id++) {
            cddb_entity_t e = make_entity_int(id, "bal", (uint32_t)(id * 10u));
            ASSERT_TRUE(cddb_embedded_insert_entity(&db, &e));
            cddb_entity_destroy(&e);
        }
        cddb_entity_t u = make_entity_int(10u, "bal", 7777u);
        ASSERT_TRUE(cddb_embedded_insert_entity(&db, &u));
        cddb_entity_destroy(&u);
        ASSERT_TRUE(cddb_embedded_delete(&db, 3u));
        cddb_embedded_destroy(&db);
    }
    {
        cddb_embedded_db_t db;
        ASSERT_TRUE(cddb_embedded_open(&db, dir, CDDB_WAL_SYNC, 0u));
        uint32_t v = 0u;
        ASSERT_TRUE(cddb_embedded_get_int(&db, 10u, "bal", &v) && v == 7777u);
        ASSERT_TRUE(!cddb_embedded_get_int(&db, 3u, "bal", &v));
        ASSERT_TRUE(cddb_embedded_get_int(&db, 20u, "bal", &v) && v == 200u);
        size_t live = 0u;
        ASSERT_TRUE(cddb_embedded_compact(&db, &live) && live == 19u);
        cddb_embedded_destroy(&db);
    }
    {
        cddb_embedded_db_t db;
        ASSERT_TRUE(cddb_embedded_open(&db, dir, CDDB_WAL_SYNC, 0u));
        uint32_t v = 0u;
        ASSERT_TRUE(cddb_table_live_entities(&db.table) == 19u);
        ASSERT_TRUE(cddb_embedded_get_int(&db, 10u, "bal", &v) && v == 7777u);
        ASSERT_TRUE(!cddb_embedded_get_int(&db, 3u, "bal", &v));
        cddb_embedded_destroy(&db);
    }
    rm_tmp_dir(dir);
}

static void std_wal_async_group_commit_and_shutdown(void) {
    char dir[128];
    make_tmp_dir(dir, sizeof(dir), "async_wal");
    {
        cddb_embedded_db_t db;
        ASSERT_TRUE(cddb_embedded_open(&db, dir, CDDB_WAL_ASYNC_GROUP_COMMIT, 5u));
        for (uint64_t id = 1u; id <= 50u; id++) {
            cddb_entity_t e = make_entity_int(id, "hits", (uint32_t)id);
            ASSERT_TRUE(cddb_embedded_insert_entity(&db, &e));
            cddb_entity_destroy(&e);
        }
        ASSERT_TRUE(cddb_embedded_sync(&db));
        cddb_embedded_destroy(&db);
    }
    cddb_embedded_db_t rec;
    ASSERT_TRUE(cddb_embedded_open(&rec, dir, CDDB_WAL_SYNC, 0u));
    uint32_t v = 0u;
    ASSERT_TRUE(cddb_table_live_entities(&rec.table) == 50u);
    ASSERT_TRUE(cddb_embedded_get_int(&rec, 42u, "hits", &v) && v == 42u);
    cddb_embedded_destroy(&rec);
    rm_tmp_dir(dir);
}

static void std_disp_cb(const cddb_query_result_t *res, void *ctx) {
    uint32_t *out = (uint32_t *)ctx;
    if (res->kind == CDDB_RES_NONE) out[0] = 1u;
    else if (res->kind == CDDB_RES_INT) out[1] = res->int_val;
}

static void std_dispatcher_async_commit_compact_and_reopen(void) {
    char dir[128];
    make_tmp_dir(dir, sizeof(dir), "async_disp");
    {
        cddb_dispatcher_t db;
        ASSERT_TRUE(cddb_dispatcher_init(&db, dir, true, (cddb_cache_config_t){ false }));
        cddb_partition_writer_t tx;
        ASSERT_TRUE(cddb_dispatcher_register(&db, "orders", CDDB_WAL_ASYNC_GROUP_COMMIT, 5u, &tx));
        for (uint64_t id = 1u; id <= 25u; id++) {
            cddb_entity_t e = make_entity_int(id, "amt", (uint32_t)(id * 100u));
            cddb_write_cmd_t cmd = cddb_cmd_insert(&e);
            cddb_signal_t *s = cddb_writer_commit_async(tx, &cmd);
            ASSERT_TRUE(cddb_signal_wait(s, NULL));
            cddb_signal_release(s);
            cddb_write_cmd_destroy(&cmd);
            cddb_entity_destroy(&e);
        }
        cddb_write_cmd_t del = cddb_cmd_delete(5u);
        cddb_signal_t *sd = cddb_writer_commit_async(tx, &del);
        ASSERT_TRUE(cddb_signal_wait(sd, NULL));
        cddb_signal_release(sd);
        size_t live = 0u;
        cddb_signal_t *sc = cddb_writer_compact_async(tx);
        ASSERT_TRUE(cddb_signal_wait(sc, &live) && live == 24u);
        cddb_signal_release(sc);
        cddb_dispatcher_destroy(&db);
    }
    cddb_dispatcher_t reopened;
    ASSERT_TRUE(cddb_dispatcher_init(&reopened, dir, true, (cddb_cache_config_t){ false }));
    cddb_partition_writer_t tx;
    ASSERT_TRUE(cddb_dispatcher_register(&reopened, "orders", CDDB_WAL_SYNC, 0u, &tx));
    uint32_t out[2] = { 0u, 0u };
    cddb_query_node_t nodes[2] = {
        { CDDB_Q_GET, 5u, 0u, "amt", NULL, DC_CMP_GT, 0u, CDDB_AGG_SUM },
        { CDDB_Q_GET, 25u, 0u, "amt", NULL, DC_CMP_GT, 0u, CDDB_AGG_SUM }
    };
    cddb_dispatcher_execute_batch(&reopened, "orders", nodes, 2u, std_disp_cb, out);
    ASSERT_TRUE(out[0] == 1u && out[1] == 2500u);
    cddb_dispatcher_destroy(&reopened);
    rm_tmp_dir(dir);
}

static void std_columnar_snapshot_projection_restore_and_crc_check(void) {
    char dir[128], snap_path[160], db_dir[160];
    make_tmp_dir(dir, sizeof(dir), "cdcs_snap");
    snprintf(snap_path, sizeof(snap_path), "%s/radar.cdcs", dir);
    snprintf(db_dir, sizeof(db_dir), "%s/db", dir);
    cddb_fs_t *fs = cddb_std_fs_new();
    cddb_embedded_db_t db;
    ASSERT_TRUE(cddb_embedded_open(&db, db_dir, CDDB_WAL_SYNC, 0u));
    for (uint64_t id = 1u; id <= 10u; id++) {
        cddb_entity_t e = make_entity_int(id, "event_ts", 202000u + (uint32_t)id);
        ASSERT_TRUE(cddb_embedded_insert_entity(&db, &e));
        cddb_entity_destroy(&e);
    }
    cddb_dict_col_t dict;
    cddb_dict_col_init(&dict, 10u, 2u);
    cddb_col_t col_ts;
    cddb_col_init(&col_ts, CDDB_COL_U32);
    for (uint64_t id = 1u; id <= 10u; id++) {
        ASSERT_TRUE(cddb_dict_col_push(&dict, (id % 2u == 0u) ? "topology" : "compiler"));
        ASSERT_TRUE(cddb_col_push_u32(&col_ts, 202000u + (uint32_t)id));
    }
    cddb_snapshot_writer_t w;
    cddb_snapshot_writer_init(&w);
    ASSERT_TRUE(cddb_snapshot_writer_add_table(&w, &db.table));
    ASSERT_TRUE(cddb_snapshot_writer_add_u32(&w, "cut_ts", &col_ts));
    ASSERT_TRUE(cddb_snapshot_writer_add_dict(&w, "term", &dict));
    ASSERT_TRUE(cddb_snapshot_writer_write_to(&w, fs, snap_path));
    cddb_snapshot_writer_destroy(&w);
    cddb_dict_col_destroy(&dict);
    cddb_col_destroy(&col_ts);

    cddb_col_t lts;
    ASSERT_TRUE(cddb_snapshot_load_u32_column(fs, snap_path, "cut_ts", &lts));
    ASSERT_TRUE(cddb_col_count_cmp(&lts, DC_CMP_LE, 202005u) == 5u);
    cddb_col_destroy(&lts);
    cddb_dict_col_t ldict;
    ASSERT_TRUE(cddb_snapshot_load_dict_column(fs, snap_path, "term", &ldict));
    ASSERT_TRUE(cddb_dict_col_count_eq(&ldict, "topology") == 5u);
    cddb_dict_col_destroy(&ldict);

    cddb_table_t restored;
    ASSERT_TRUE(cddb_table_init(&restored, 16u));
    size_t live = 0u;
    ASSERT_TRUE(cddb_snapshot_load_into_table(fs, snap_path, &restored, &live) && live == 10u);
    cddb_table_destroy(&restored);

    cddb_buf_t raw;
    ASSERT_TRUE(fs->read_all(fs, snap_path, &raw));
    raw.data[0] = 'X';
    ASSERT_TRUE(fs->write_all(fs, snap_path, raw.data, raw.len));
    cddb_buf_destroy(&raw);
    cddb_cdcs_meta_t *meta = NULL; size_t nm = 0u;
    ASSERT_TRUE(!cddb_snapshot_read_directory(fs, snap_path, &meta, &nm));

    cddb_embedded_destroy(&db);
    cddb_fs_destroy(fs);
    rm_tmp_dir(dir);
}

static void embedded_db_ttl_expiry_and_idle_next_deadline(void) {
    cddb_fs_t *fs = cddb_memory_fs_new();
    cddb_embedded_db_t db;
    ASSERT_TRUE(cddb_embedded_open_memory(&db, "/v4_ttl", fs, true));
    uint64_t dl = 0ULL;
    ASSERT_TRUE(!cddb_ttl_cache_next_deadline(&db.ttl_cache, &dl));
    ASSERT_TRUE(cddb_ttl_cache_active_timers(&db.ttl_cache) == 0u);

    dc_tls_handle_t *h = cddb_ttl_cache_register(&db.ttl_cache);
    cddb_entity_t e1 = make_entity_int(101u, "score", 42u), e2 = make_entity_int(102u, "score", 84u);
    ASSERT_TRUE(cddb_embedded_insert_with_ttl(&db, &e1, 50u, 100u, h));
    ASSERT_TRUE(cddb_embedded_insert_with_ttl(&db, &e2, 200u, 100u, h));
    cddb_entity_destroy(&e1); cddb_entity_destroy(&e2);

    ASSERT_TRUE(cddb_ttl_cache_next_deadline(&db.ttl_cache, &dl) && dl == 150ULL);
    ASSERT_TRUE(cddb_ttl_cache_active_timers(&db.ttl_cache) >= 2u);

    cddb_entity_arc_t *g1 = cddb_embedded_get_ttl(&db, 101u, 149u, h);
    ASSERT_TRUE(g1 && *cddb_entity_get_int(&g1->entity, "score") == 42u);
    cddb_entity_arc_release(g1);
    ASSERT_TRUE(cddb_embedded_get_ttl(&db, 101u, 150u, h) == NULL);
    cddb_entity_arc_t *g2 = cddb_embedded_get_ttl(&db, 102u, 150u, h);
    ASSERT_TRUE(g2 && *cddb_entity_get_int(&g2->entity, "score") == 84u);
    cddb_entity_arc_release(g2);

    size_t ev = cddb_embedded_sweep_expired(&db, 150u, h);
    ASSERT_TRUE(ev >= 1u);
    ASSERT_TRUE(cddb_ttl_cache_next_deadline(&db.ttl_cache, &dl) && dl == 300ULL);
    uint32_t dur_v = 0u;
    ASSERT_TRUE(cddb_embedded_get_int(&db, 101u, "score", &dur_v) && dur_v == 42u);

    (void)cddb_embedded_sweep_expired(&db, 400u, h);
    ASSERT_TRUE(!cddb_ttl_cache_next_deadline(&db.ttl_cache, &dl));
    ASSERT_TRUE(cddb_ttl_cache_active_timers(&db.ttl_cache) == 0u);
    cddb_ttl_cache_unregister(h);
    cddb_embedded_destroy(&db);
    cddb_fs_destroy(fs);
}

static void embedded_db_compress_u32_column_to_warm_and_o1_lookup(void) {
    const size_t n = 4096u;
    cddb_fs_t *fs = cddb_memory_fs_new();
    cddb_embedded_db_t db;
    ASSERT_TRUE(cddb_embedded_open_memory(&db, "/v4_warm", fs, false));
    for (size_t i = 0; i < n; i++) {
        cddb_entity_t e = make_entity_int(i, "score", 10000u + (uint32_t)(i % 128u));
        ASSERT_TRUE(cddb_embedded_insert_entity(&db, &e));
        cddb_entity_destroy(&e);
    }
    size_t raw_b = 0u, comp_b = 0u;
    ASSERT_TRUE(cddb_embedded_compress_u32_warm(&db, "score", &raw_b, &comp_b));
    ASSERT_TRUE(raw_b == n * sizeof(uint32_t) && comp_b * 3u < raw_b);
    for (size_t i = 0; i < n; i++) {
        uint32_t v = 0u;
        ASSERT_TRUE(cddb_embedded_get_warm_u32_at(&db, "score", i, &v) && v == 10000u + (uint32_t)(i % 128u));
    }
    uint32_t oob = 0u;
    ASSERT_TRUE(!cddb_embedded_get_warm_u32_at(&db, "score", n, &oob));
    dc_cold_tier_stats_t st = cddb_warm_store_stats(&db.warm_store);
    ASSERT_TRUE(st.pages == 1u && st.compressed_bytes > 0u);
    cddb_embedded_destroy(&db);
    cddb_fs_destroy(fs);
}

static uint64_t f64_bits(double x) { uint64_t b = 0ULL; memcpy(&b, &x, 8u); return b; }
static double bits_f64(uint64_t b) { double x = 0.0; memcpy(&x, &b, 8u); return x; }

static void compressed_warm_store_bit_exact_f64_roundtrip(void) {
    cddb_warm_store_t store;
    ASSERT_TRUE(cddb_warm_store_init(&store, NULL));
    double vals[512];
    vals[0] = 0.0;
    vals[1] = -0.0;
    vals[2] = bits_f64(1ULL);
    vals[3] = bits_f64(0x000000000000002aULL);
    vals[4] = bits_f64(0x7FF0000000000000ULL);
    vals[5] = bits_f64(0xFFF0000000000000ULL);
    vals[6] = bits_f64(0x7FF8000000000001ULL);
    vals[7] = bits_f64(0x7FF8000000001337ULL);
    for (size_t i = 0; i < 504u; i++) vals[8u + i] = 1000.0 + (double)i * 0.25;

    size_t rb = 0u, cb = 0u;
    ASSERT_TRUE(cddb_warm_store_publish_f64(&store, "telemetry", vals, 512u, &rb, &cb));
    ASSERT_TRUE(rb == 512u * 8u && cb > 0u);
    double *dec = NULL; size_t dlen = 0u;
    ASSERT_TRUE(cddb_warm_store_decode_f64(&store, "telemetry", &dec, &dlen) && dlen == 512u);
    for (size_t i = 0; i < 512u; i++) ASSERT_TRUE(f64_bits(dec[i]) == f64_bits(vals[i]));
    free(dec);
    cddb_warm_store_destroy(&store);
}

typedef struct {
    cddb_ttl_cache_t *cache;
    size_t tid;
    size_t items;
    size_t steps;
} ttl_thr_ctx_t;

static void *ttl_thr_fn(void *arg) {
    ttl_thr_ctx_t *c = (ttl_thr_ctx_t *)arg;
    dc_tls_handle_t *h = cddb_ttl_cache_register(c->cache);
    for (size_t s = 0; s < c->steps; s++) {
        uint64_t id = (uint64_t)((c->tid * 37u + s) % c->items);
        cddb_entity_arc_t *ent = cddb_ttl_cache_get_live(c->cache, 0u, id, 120u, h);
        if (ent) {
            ASSERT_TRUE(*cddb_entity_get_int(&ent->entity, "tier") == (uint32_t)id);
            cddb_entity_arc_release(ent);
        }
    }
    cddb_ttl_cache_unregister(h);
    return NULL;
}

static void ttl_entity_cache_4_thread_concurrency(void) {
    cddb_ttl_cache_t cache;
    ASSERT_TRUE(cddb_ttl_cache_init(&cache, (cddb_cache_config_t){ false }));
    dc_tls_handle_t *mh = cddb_ttl_cache_register(&cache);
    for (uint64_t id = 0u; id < 200u; id++) {
        cddb_entity_t e = make_entity_int(id, "tier", (uint32_t)id);
        cddb_entity_arc_t *arc = cddb_entity_arc_new(&e);
        ASSERT_TRUE(cddb_ttl_cache_insert(&cache, 0u, arc, (id % 2u == 0u) ? 50u : 500u, 100u, mh));
        cddb_entity_arc_release(arc);
        cddb_entity_destroy(&e);
    }
    pthread_t ths[4];
    ttl_thr_ctx_t ctxs[4];
    for (size_t t = 0; t < 4u; t++) {
        ctxs[t] = (ttl_thr_ctx_t){ &cache, t, 200u, 500u };
        ASSERT_TRUE(pthread_create(&ths[t], NULL, ttl_thr_fn, &ctxs[t]) == 0);
    }
    for (size_t t = 0; t < 4u; t++) pthread_join(ths[t], NULL);

    ASSERT_TRUE(cddb_ttl_cache_sweep_expired(&cache, 150u, mh) > 0u);
    for (uint64_t id = 0u; id < 200u; id++) {
        cddb_entity_arc_t *g = cddb_ttl_cache_get_live(&cache, 0u, id, 150u, mh);
        if (id % 2u == 0u) ASSERT_TRUE(g == NULL);
        else { ASSERT_TRUE(g != NULL); cddb_entity_arc_release(g); }
    }
    (void)cddb_ttl_cache_sweep_expired(&cache, 700u, mh);
    uint64_t dl = 0ULL;
    ASSERT_TRUE(!cddb_ttl_cache_next_deadline(&cache, &dl));
    cddb_ttl_cache_unregister(mh);
    cddb_ttl_cache_destroy(&cache);
}

typedef struct {
    cddb_warm_store_t *store;
    size_t tid;
    size_t n;
} warm_thr_ctx_t;

static void *warm_thr_fn(void *arg) {
    warm_thr_ctx_t *c = (warm_thr_ctx_t *)arg;
    cddb_warm_read_handle_t rh;
    ASSERT_TRUE(cddb_warm_read_handle_init(&rh, c->store));
    for (size_t s = 0; s < 2000u; s++) {
        size_t idx = (c->tid * 17u + s) % c->n;
        uint32_t got = 0u;
        ASSERT_TRUE(cddb_warm_read_handle_get_u32_at(&rh, "warm_col", idx, &got));
        ASSERT_TRUE(got == 5000u + (uint32_t)(idx & 63u));
    }
    cddb_warm_read_handle_destroy(&rh);
    return NULL;
}

static void v5_compressed_warm_store_rcu_concurrent_reads(void) {
    const size_t n = 4096u;
    uint32_t *vals = (uint32_t *)malloc(n * sizeof(uint32_t));
    for (size_t i = 0; i < n; i++) vals[i] = 5000u + (uint32_t)(i & 63u);
    cddb_warm_store_t store;
    ASSERT_TRUE(cddb_warm_store_init(&store, NULL));
    size_t rb = 0u, cb = 0u;
    ASSERT_TRUE(cddb_warm_store_publish_u32(&store, "warm_col", vals, n, &rb, &cb) && rb > cb);
    free(vals);

    pthread_t ths[4];
    warm_thr_ctx_t ctxs[4];
    for (size_t t = 0; t < 4u; t++) {
        ctxs[t] = (warm_thr_ctx_t){ &store, t, n };
        ASSERT_TRUE(pthread_create(&ths[t], NULL, warm_thr_fn, &ctxs[t]) == 0);
    }
    for (size_t t = 0; t < 4u; t++) pthread_join(ths[t], NULL);
    ASSERT_TRUE(cddb_warm_store_stats(&store).pages == 1u);
    ASSERT_TRUE(cddb_warm_store_remove(&store, "warm_col"));
    ASSERT_TRUE(cddb_warm_store_stats(&store).pages == 0u);
    cddb_warm_store_destroy(&store);
}

int main(void) {
    int passed = 0;
    RUN_TEST(slice8_crc32_bit_exact_parity_across_lengths);
    RUN_TEST(embedded_table_dod_neon_and_query_batch);
    RUN_TEST(crc32_wal_and_storage_recovery_truncated_tail);
    RUN_TEST(embedded_db_cold_eviction_and_dualcache_promotion);
    RUN_TEST(dispatcher_multi_partition_concurrent_readers_writers);
    RUN_TEST(paged_column_cow_shares_untouched_pages);
    RUN_TEST(wal_crash_recovery_backfills_storage_for_cold_evict);
    RUN_TEST(dispatcher_async_futures_commit_flush_compact_and_shutdown);
    RUN_TEST(multipage_cmp_and_dict_column_neon);
    RUN_TEST(columnar_snapshot_projection_and_table_restore);
    RUN_TEST(schema_macro_query_macro_and_text_dsl);
    RUN_TEST(v5_read_handle_aggregates_and_sharded_cow_directory);
    RUN_TEST(std_embedded_db_wal_sync_reopen_and_compact);
    RUN_TEST(std_wal_async_group_commit_and_shutdown);
    RUN_TEST(std_dispatcher_async_commit_compact_and_reopen);
    RUN_TEST(std_columnar_snapshot_projection_restore_and_crc_check);
    RUN_TEST(embedded_db_ttl_expiry_and_idle_next_deadline);
    RUN_TEST(embedded_db_compress_u32_column_to_warm_and_o1_lookup);
    RUN_TEST(compressed_warm_store_bit_exact_f64_roundtrip);
    RUN_TEST(ttl_entity_cache_4_thread_concurrency);
    RUN_TEST(v5_compressed_warm_store_rcu_concurrent_reads);
    printf("ALL_TESTS_PASS: %d/21\n", passed);
    return 0;
}
