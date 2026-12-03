#ifndef CDDB_H
#define CDDB_H

#include "dc_prim.h"
#include "dualcache.h"
#include <pthread.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define CDDB_PAGE_ROWS 4096u
#define CDDB_DIR_SHARDS 256u
#define CDDB_FRAME_HEADER_LEN 12u
#define CDDB_CDCS_HEADER_LEN 20u
#define CDDB_CDCS_VERSION 1u
#define CDDB_COLD_SETS 8192u
#define CDDB_COLD_WAYS 4u
#define CDDB_COLD_TLS_CAP 256u
#define CDDB_COLD_TOTAL_CAP 65536u
#define CDDB_PARTITION_QUEUE_CAP 4096u
#define CDDB_MAX_THREADS 64u

typedef enum {
    CDDB_AGG_SUM = 0, CDDB_AGG_AVG = 1, CDDB_AGG_MIN = 2, CDDB_AGG_MAX = 3, CDDB_AGG_COUNT = 4
} cddb_agg_op_t;

typedef struct {
    bool present;
    cddb_agg_op_t op;
    uint64_t sum;
    double avg;
    uint32_t min_val, max_val;
    size_t count;
} cddb_agg_out_t;

typedef enum { CDDB_COL_U32 = 0, CDDB_COL_STR = 1, CDDB_COL_BLOB = 2 } cddb_col_kind_t;

typedef struct { uint8_t *data; size_t len, cap; } cddb_buf_t;
typedef struct { const uint8_t *ptr; size_t len; } cddb_slice_t;
typedef struct { uint8_t *ptr; size_t len; } cddb_blob_t;

bool cddb_grow(void **arr, size_t *cap, size_t len, size_t esz);
char *cddb_strdup_n(const char *s, size_t n);
char *cddb_join_path(const char *dir, const char *leaf);

static inline void cddb_buf_init(cddb_buf_t *b) { if (b) memset(b, 0, sizeof(*b)); }
void cddb_buf_destroy(cddb_buf_t *b);
bool cddb_buf_reserve(cddb_buf_t *b, size_t extra);
bool cddb_buf_push_bytes(cddb_buf_t *b, const void *p, size_t n);
bool cddb_buf_push_le(cddb_buf_t *b, uint64_t v, size_t nbytes);
bool cddb_buf_push_len_bytes(cddb_buf_t *b, const void *p, size_t n);
#define cddb_buf_push_u8(b, v) cddb_buf_push_le((b), (uint64_t)(v), 1u)
#define cddb_buf_push_u32(b, v) cddb_buf_push_le((b), (uint64_t)(v), 4u)
#define cddb_buf_push_u64(b, v) cddb_buf_push_le((b), (uint64_t)(v), 8u)

bool cddb_read_le(const uint8_t *buf, size_t len, size_t *pos, size_t nb, uint64_t *out);
bool cddb_read_bytes(const uint8_t *buf, size_t len, size_t *pos, const uint8_t **out_p, size_t *out_l);
static inline bool cddb_read_u32(const uint8_t *b, size_t l, size_t *p, uint32_t *o) {
    uint64_t v = 0; if (!cddb_read_le(b, l, p, 4u, &v)) return false; *o = (uint32_t)v; return true;
}
static inline bool cddb_read_u64(const uint8_t *b, size_t l, size_t *p, uint64_t *o) {
    return cddb_read_le(b, l, p, 8u, o);
}

uint32_t cddb_crc32_ieee(const void *data, size_t len);
bool cddb_encode_frame(const void *payload, size_t len, cddb_buf_t *out);
size_t cddb_decode_frames(const uint8_t *bytes, size_t len, cddb_slice_t **out_frames, size_t *out_valid_end);

/* Entity & Write Commands */
typedef struct {
    char *key;
    uint32_t u32_val;
    char *str_val;
    uint8_t *blob_val;
    size_t blob_len;
} cddb_kv_pair_t;

typedef struct { cddb_kv_pair_t *items; size_t len, cap; } cddb_attr_map_t;

typedef struct {
    uint64_t entity_id;
    cddb_attr_map_t fam[3]; /* 0=str, 1=int, 2=blob */
} cddb_entity_t;

typedef struct { _Atomic uint32_t refcnt; cddb_entity_t entity; } cddb_entity_arc_t;

typedef enum { CDDB_CMD_INSERT = 0, CDDB_CMD_BATCH_INSERT = 1, CDDB_CMD_DELETE = 2 } cddb_cmd_kind_t;

typedef struct {
    cddb_cmd_kind_t kind;
    cddb_entity_t entity;
    cddb_entity_t *batch;
    size_t batch_len;
    uint64_t entity_id;
} cddb_write_cmd_t;

void cddb_entity_init(cddb_entity_t *e, uint64_t entity_id);
void cddb_entity_destroy(cddb_entity_t *e);
bool cddb_entity_clone(cddb_entity_t *dst, const cddb_entity_t *src);
bool cddb_entity_set_int(cddb_entity_t *e, const char *key, uint32_t val);
bool cddb_entity_set_str(cddb_entity_t *e, const char *key, const char *val);
bool cddb_entity_set_blob(cddb_entity_t *e, const char *key, const uint8_t *val, size_t len);
const uint32_t *cddb_entity_get_int(const cddb_entity_t *e, const char *key);
const char *cddb_entity_get_str(const cddb_entity_t *e, const char *key);
bool cddb_entity_encode(const cddb_entity_t *e, cddb_buf_t *out);
bool cddb_entity_decode_from(const uint8_t *buf, size_t len, size_t *pos, cddb_entity_t *out);

cddb_entity_arc_t *cddb_entity_arc_new(const cddb_entity_t *src);
cddb_entity_arc_t *cddb_entity_arc_retain(cddb_entity_arc_t *arc);
void cddb_entity_arc_release(cddb_entity_arc_t *arc);

void cddb_write_cmd_destroy(cddb_write_cmd_t *cmd);
cddb_write_cmd_t cddb_cmd_insert(const cddb_entity_t *e);
cddb_write_cmd_t cddb_cmd_batch_insert(const cddb_entity_t *items, size_t len);
cddb_write_cmd_t cddb_cmd_delete(uint64_t entity_id);
bool cddb_write_cmd_clone(cddb_write_cmd_t *dst, const cddb_write_cmd_t *src);
bool cddb_write_cmd_encode(const cddb_write_cmd_t *cmd, cddb_buf_t *out);
bool cddb_write_cmd_decode(const uint8_t *buf, size_t len, cddb_write_cmd_t *out);

typedef struct {
    _Atomic uint32_t refcnt;
    pthread_mutex_t mu;
    pthread_cond_t cv;
    bool done, ok;
    size_t value;
    char err[96];
} cddb_signal_t;

cddb_signal_t *cddb_signal_new(void);
cddb_signal_t *cddb_signal_retain(cddb_signal_t *s);
void cddb_signal_release(cddb_signal_t *s);
void cddb_signal_complete(cddb_signal_t *s, bool ok, size_t value, const char *err);
bool cddb_signal_is_done(cddb_signal_t *s);
bool cddb_signal_wait(cddb_signal_t *s, size_t *out_val);

/* DOD Paged Columns, StringDict & TableEngine */
typedef struct {
    _Atomic uint32_t refcnt;
    cddb_col_kind_t kind;
    size_t len, cap;
    uint64_t *valid;
    size_t valid_len, valid_cap;
    union { uint32_t *u32; char **str; cddb_blob_t *blob; } data;
} cddb_page_t;

typedef struct {
    cddb_col_kind_t kind;
    cddb_page_t **pages;
    size_t num_pages, cap_pages, len;
} cddb_col_t;

bool cddb_page_is_valid(const cddb_page_t *p, size_t idx);
void cddb_col_init(cddb_col_t *col, cddb_col_kind_t kind);
bool cddb_col_init_with_capacity(cddb_col_t *col, cddb_col_kind_t kind, size_t rows);
void cddb_col_destroy(cddb_col_t *col);
bool cddb_col_clone(cddb_col_t *dst, const cddb_col_t *src);
bool cddb_col_is_valid(const cddb_col_t *col, size_t idx);
bool cddb_col_set_raw(cddb_col_t *col, size_t idx, uint32_t u32, const void *ptr, size_t len);
#define cddb_col_set_u32(c, i, v) cddb_col_set_raw((c), (i), (v), NULL, 0u)
#define cddb_col_set_str(c, i, s) cddb_col_set_raw((c), (i), 0u, (s), strlen(s))
#define cddb_col_set_blob(c, i, p, l) cddb_col_set_raw((c), (i), 0u, (p), (l))
static inline bool cddb_col_push_u32(cddb_col_t *c, uint32_t v) {
    return c && cddb_col_set_u32(c, c->len, v);
}
bool cddb_col_clear_slot(cddb_col_t *col, size_t idx);
const void *cddb_col_get_raw(const cddb_col_t *col, size_t idx);
static inline const uint32_t *cddb_col_get_u32(const cddb_col_t *c, size_t i) {
    return (c && c->kind == CDDB_COL_U32) ? (const uint32_t *)cddb_col_get_raw(c, i) : NULL;
}
static inline const char *cddb_col_get_str(const cddb_col_t *c, size_t i) {
    const char *const *p = (c && c->kind == CDDB_COL_STR) ? (const char *const *)cddb_col_get_raw(c, i) : NULL;
    return p ? *p : NULL;
}
static inline const cddb_blob_t *cddb_col_get_blob(const cddb_col_t *c, size_t i) {
    return (c && c->kind == CDDB_COL_BLOB) ? (const cddb_blob_t *)cddb_col_get_raw(c, i) : NULL;
}
size_t cddb_col_collect_valid_u32(const cddb_col_t *col, uint32_t **out_vals);
size_t cddb_col_count_cmp(const cddb_col_t *col, dc_cmp_op_t op, uint32_t thresh);
uint64_t cddb_col_sum_cmp(const cddb_col_t *col, dc_cmp_op_t op, uint32_t thresh);
size_t cddb_col_filter_cmp(const cddb_col_t *col, dc_cmp_op_t op, uint32_t thresh, uint32_t **out, size_t *cap);
cddb_agg_out_t cddb_col_aggregate(const cddb_col_t *col, cddb_agg_op_t op);
bool cddb_col_encode(const cddb_col_t *col, cddb_buf_t *out);
bool cddb_col_decode(const uint8_t *buf, size_t len, size_t *pos, cddb_col_kind_t kind, cddb_col_t *out);

typedef struct {
    char **values;
    size_t len, cap, hash_cap;
    uint32_t *hash_slots;
} cddb_string_dict_t;

typedef struct { cddb_string_dict_t dict; cddb_col_t codes; } cddb_dict_col_t;

void cddb_dict_col_init(cddb_dict_col_t *dc, size_t rows_hint, size_t dict_hint);
void cddb_dict_col_destroy(cddb_dict_col_t *dc);
bool cddb_dict_col_set(cddb_dict_col_t *dc, size_t row, const char *val);
static inline bool cddb_dict_col_push(cddb_dict_col_t *dc, const char *v) {
    return dc && cddb_dict_col_set(dc, dc->codes.len, v);
}
static inline bool cddb_dict_col_clear_slot(cddb_dict_col_t *dc, size_t r) {
    return dc && cddb_col_clear_slot(&dc->codes, r);
}
const char *cddb_dict_col_get(const cddb_dict_col_t *dc, size_t row);
size_t cddb_dict_col_count_eq(const cddb_dict_col_t *dc, const char *val);
size_t cddb_dict_col_filter_eq(const cddb_dict_col_t *dc, const char *val, uint32_t **out, size_t *cap);
bool cddb_dict_col_encode(const cddb_dict_col_t *dc, cddb_buf_t *out);
bool cddb_dict_col_decode(const uint8_t *buf, size_t len, size_t *pos, cddb_dict_col_t *out);

typedef struct { uint64_t key, val_a, val_b; } cddb_idx_kv_t;
typedef struct {
    _Atomic uint32_t refcnt;
    cddb_idx_kv_t *entries;
    uint8_t *states;
    size_t cap, len, tombstones;
} cddb_idx_shard_t;
typedef struct { cddb_idx_shard_t *shards[CDDB_DIR_SHARDS]; size_t len; } cddb_sharded_idx_t;

void cddb_sharded_idx_init(cddb_sharded_idx_t *idx);
void cddb_sharded_idx_destroy(cddb_sharded_idx_t *idx);
bool cddb_sharded_idx_clone(cddb_sharded_idx_t *dst, const cddb_sharded_idx_t *src);
bool cddb_sharded_idx_get(const cddb_sharded_idx_t *idx, uint64_t key, uint64_t *a, uint64_t *b);
bool cddb_sharded_idx_insert(cddb_sharded_idx_t *idx, uint64_t key, uint64_t a, uint64_t b, bool *ins_new);
bool cddb_sharded_idx_remove(cddb_sharded_idx_t *idx, uint64_t key, uint64_t *old_a, uint64_t *old_b);

typedef struct { _Atomic uint32_t refcnt; uint64_t *items; size_t len, cap; } cddb_cow_u64_t;
typedef struct { char *name; dc_rcu_cell_t rcu; } cddb_named_col_t;

typedef struct {
    cddb_sharded_idx_t entity_to_row;
    cddb_cow_u64_t *row_to_entity;
    cddb_cow_u64_t *free_rows;
    cddb_named_col_t **cols[3]; /* 0=u32, 1=str, 2=blob */
    size_t num_cols[3];
} cddb_table_snap_t;

typedef struct {
    dc_qsbr_collector_t collector;
    dc_rcu_cell_t snapshot;
    dc_spin_mutex_t writer_lock;
    cddb_table_snap_t *writer_snap;
} cddb_table_t;

bool cddb_table_init(cddb_table_t *t, size_t max_threads);
void cddb_table_destroy(cddb_table_t *t);
cddb_table_snap_t *cddb_table_snap_new(void);
void cddb_table_snap_destroy(cddb_table_snap_t *s);
bool cddb_table_snap_attach_col(cddb_table_snap_t *snap, const char *name, cddb_col_t col);
bool cddb_cow_u64_push(cddb_cow_u64_t **vecp, uint64_t val);
static inline const cddb_table_snap_t *cddb_table_load_snap(const cddb_table_t *t, const dc_qsbr_guard_t *g) {
    return (const cddb_table_snap_t *)dc_rcu_cell_load(&t->snapshot, g);
}
const cddb_col_t *cddb_snap_find_col(
    const cddb_table_snap_t *snap, cddb_col_kind_t kind, const char *name, const dc_qsbr_guard_t *g);
bool cddb_table_apply_batch(cddb_table_t *t, const cddb_write_cmd_t *cmds, size_t count);
bool cddb_table_evict_from_memory(cddb_table_t *t, uint64_t entity_id, bool *was_present);
bool cddb_table_snapshot_entity(cddb_table_t *t, uint64_t entity_id, cddb_entity_t *out);
bool cddb_table_replace_snapshot(cddb_table_t *t, cddb_table_snap_t *next_snap);
size_t cddb_table_live_entities(cddb_table_t *t);

/* Query & DSL */
typedef enum {
    CDDB_Q_GET = 0, CDDB_Q_LINK = 1, CDDB_Q_RANGE = 2, CDDB_Q_SCAN = 3,
    CDDB_Q_FILTER_CMP = 4, CDDB_Q_COUNT_CMP = 5, CDDB_Q_SUM_CMP = 6, CDDB_Q_AGGREGATE = 7
} cddb_query_kind_t;

typedef struct {
    cddb_query_kind_t kind;
    uint64_t entity_id;
    size_t len;
    const char *attr, *target_attr;
    dc_cmp_op_t cmp_op;
    uint32_t threshold;
    cddb_agg_op_t agg_op;
} cddb_query_node_t;

typedef enum {
    CDDB_RES_NONE = 0, CDDB_RES_INT = 1, CDDB_RES_STR = 2, CDDB_RES_BLOB = 3,
    CDDB_RES_INT_LIST = 4, CDDB_RES_INT_SUM = 5, CDDB_RES_INT_AVG = 6,
    CDDB_RES_INT_MIN = 7, CDDB_RES_INT_MAX = 8, CDDB_RES_COUNT = 9
} cddb_res_kind_t;

typedef struct {
    cddb_res_kind_t kind;
    uint32_t int_val;
    uint64_t sum_val;
    double avg_val;
    size_t count_val, blob_len, list_len;
    const char *str_val;
    const uint8_t *blob_val;
    const uint32_t *int_list;
} cddb_query_result_t;

typedef void (*cddb_query_cb)(const cddb_query_result_t *res, void *ctx);

typedef struct { cddb_query_node_t *nodes; size_t len, cap; char *arena; } cddb_parsed_query_t;
typedef struct { size_t line; char message[64]; } cddb_parse_error_t;

bool cddb_parse_query(const char *input, cddb_parsed_query_t *out, cddb_parse_error_t *err);
void cddb_parsed_query_destroy(cddb_parsed_query_t *q);
void cddb_query_execute(
    const dc_qsbr_guard_t *g, const cddb_table_t *table, uint32_t **scratch, size_t *scap,
    const cddb_query_node_t *nodes, size_t num_nodes, cddb_query_cb cb, void *ctx);

/* Filesystem, WAL, Storage & CDCS */
typedef struct cddb_fs cddb_fs_t;
struct cddb_fs {
    bool is_std;
    void *impl;
    bool (*create_dir_all)(cddb_fs_t *fs, const char *path);
    bool (*read_all)(cddb_fs_t *fs, const char *path, cddb_buf_t *out);
    bool (*read_range)(cddb_fs_t *fs, const char *path, uint64_t off, size_t len, cddb_buf_t *out);
    bool (*write_all)(cddb_fs_t *fs, const char *path, const void *data, size_t len);
    bool (*append_all)(cddb_fs_t *fs, const char *path, const void *data, size_t len, uint64_t *off);
    bool (*truncate_file)(cddb_fs_t *fs, const char *path, uint64_t new_len);
    bool (*rename_file)(cddb_fs_t *fs, const char *from, const char *to);
    bool (*exists)(cddb_fs_t *fs, const char *path);
    void (*destroy)(cddb_fs_t *fs);
};

cddb_fs_t *cddb_memory_fs_new(void);
cddb_fs_t *cddb_std_fs_new(void);
static inline void cddb_fs_destroy(cddb_fs_t *fs) { if (fs && fs->destroy) fs->destroy(fs); }

typedef enum { CDDB_WAL_NOOP = 0, CDDB_WAL_SYNC = 1, CDDB_WAL_ASYNC_GROUP_COMMIT = 2 } cddb_wal_mode_t;
typedef struct cddb_wal cddb_wal_t;

cddb_wal_t *cddb_wal_noop_new(void);
cddb_wal_t *cddb_wal_memory_new(const char *path, cddb_fs_t *fs);
cddb_wal_t *cddb_wal_std_new(const char *path, cddb_fs_t *fs, cddb_wal_mode_t mode, uint32_t ms);
cddb_wal_t *cddb_wal_std_buffered_new(const char *path, cddb_fs_t *fs);
void cddb_wal_destroy(cddb_wal_t *w);
bool cddb_wal_append(cddb_wal_t *w, const cddb_write_cmd_t *cmds, size_t count);
bool cddb_wal_sync(cddb_wal_t *w);
bool cddb_wal_replay(cddb_wal_t *w, cddb_write_cmd_t **out_cmds, size_t *out_count);
bool cddb_wal_truncate(cddb_wal_t *w);

typedef struct {
    char *dir_path, *data_path;
    cddb_fs_t *fs;
    dc_qsbr_collector_t collector;
    dc_rcu_cell_t disk_index;
    dc_spin_mutex_t write_lock;
    cddb_sharded_idx_t *write_index;
    uint64_t next_offset;
    int write_fd, read_fd;
} cddb_storage_t;

bool cddb_storage_open(cddb_storage_t *st, const char *dir_path, cddb_fs_t *fs);
void cddb_storage_destroy(cddb_storage_t *st);
bool cddb_storage_append_batch(cddb_storage_t *st, const cddb_write_cmd_t *cmds, size_t count);
bool cddb_storage_read_entity(cddb_storage_t *st, uint64_t entity_id, cddb_entity_t *out);
bool cddb_storage_compact(cddb_storage_t *st, size_t *out_live);
bool cddb_storage_sync(cddb_storage_t *st);
size_t cddb_storage_live_count(cddb_storage_t *st);
bool cddb_recover_into_table(cddb_storage_t *st, cddb_wal_t *wal, cddb_table_t *table);

typedef enum {
    CDDB_CDCS_ROW_DIR = 0, CDDB_CDCS_INT_U32 = 1, CDDB_CDCS_STR = 2, CDDB_CDCS_BLOB = 3, CDDB_CDCS_DICT = 4
} cddb_cdcs_kind_t;

typedef struct { char *name; cddb_cdcs_kind_t kind; uint64_t offset; uint32_t byte_len, crc32; } cddb_cdcs_meta_t;
typedef struct { cddb_buf_t image; cddb_cdcs_meta_t *entries; size_t len, cap; } cddb_snapshot_writer_t;

void cddb_snapshot_writer_init(cddb_snapshot_writer_t *w);
void cddb_snapshot_writer_destroy(cddb_snapshot_writer_t *w);
bool cddb_snapshot_writer_add_u32(cddb_snapshot_writer_t *w, const char *name, const cddb_col_t *col);
bool cddb_snapshot_writer_add_dict(cddb_snapshot_writer_t *w, const char *name, const cddb_dict_col_t *dc);
bool cddb_snapshot_writer_add_table(cddb_snapshot_writer_t *w, cddb_table_t *table);
bool cddb_snapshot_writer_write_to(const cddb_snapshot_writer_t *w, cddb_fs_t *fs, const char *path);
bool cddb_snapshot_read_directory(cddb_fs_t *fs, const char *path, cddb_cdcs_meta_t **out_meta, size_t *out_len);
void cddb_cdcs_meta_free(cddb_cdcs_meta_t *meta, size_t len);
bool cddb_snapshot_load_u32_column(cddb_fs_t *fs, const char *path, const char *name, cddb_col_t *out);
bool cddb_snapshot_load_dict_column(cddb_fs_t *fs, const char *path, const char *name, cddb_dict_col_t *out);
bool cddb_snapshot_load_into_table(cddb_fs_t *fs, const char *path, cddb_table_t *table, size_t *out_live);

/* DualCache-FF Tiers, EmbeddedDb & Dispatcher */
typedef struct { bool daemon_mode; } cddb_cache_config_t;
typedef struct { uint32_t partition_id, pad; uint64_t entity_id; } cddb_cache_key_t;
typedef struct { dc_cache_t inner; } cddb_cold_cache_t;
typedef struct { dc_ttl_dual_cache_t inner; } cddb_ttl_cache_t;

typedef struct {
    dc_qsbr_collector_t *collector;
    bool owns_collector;
    dc_rcu_cell_t rcu;
    dc_spin_mutex_t writer_lock;
    void *writer_snap;
} cddb_warm_store_t;

typedef struct { cddb_warm_store_t *store; dc_qsbr_participant_t part; bool valid; } cddb_warm_read_handle_t;

bool cddb_cold_cache_init(cddb_cold_cache_t *cc, cddb_cache_config_t cfg);
#define cddb_cold_cache_destroy(cc) dc_cache_destroy(&(cc)->inner)
#define cddb_cold_cache_register(cc) dc_cache_register_thread(&(cc)->inner)
#define cddb_cold_cache_unregister(h) dc_cache_unregister_thread(h)
bool cddb_cold_cache_insert(cddb_cold_cache_t *cc, uint32_t pid, cddb_entity_arc_t *ent, dc_tls_handle_t *h);
cddb_entity_arc_t *cddb_cold_cache_get(cddb_cold_cache_t *cc, uint32_t pid, uint64_t eid, dc_tls_handle_t *h);
bool cddb_cold_cache_get_with(
    cddb_cold_cache_t *cc, uint32_t pid, uint64_t eid, dc_tls_handle_t *h,
    void (*cb)(const cddb_entity_t *e, void *ctx), void *ctx);

bool cddb_ttl_cache_init(cddb_ttl_cache_t *tc, cddb_cache_config_t cfg);
#define cddb_ttl_cache_destroy(tc) dc_ttl_cache_destroy(&(tc)->inner)
#define cddb_ttl_cache_register(tc) dc_ttl_cache_register_thread(&(tc)->inner)
#define cddb_ttl_cache_unregister(h) dc_ttl_cache_unregister_thread(h)
#define cddb_ttl_cache_sweep_expired(tc, now, h) dc_ttl_cache_sweep_expired(&(tc)->inner, (now), (h))
#define cddb_ttl_cache_active_timers(tc) dc_ttl_cache_active_timers(&(tc)->inner)
bool cddb_ttl_cache_insert(
    cddb_ttl_cache_t *tc, uint32_t pid, cddb_entity_arc_t *ent, uint64_t ttl, uint64_t now, dc_tls_handle_t *h);
cddb_entity_arc_t *cddb_ttl_cache_get_live(
    cddb_ttl_cache_t *tc, uint32_t pid, uint64_t eid, uint64_t now, dc_tls_handle_t *h);
bool cddb_ttl_cache_next_deadline(cddb_ttl_cache_t *tc, uint64_t *out_tick);

bool cddb_warm_store_init(cddb_warm_store_t *ws, dc_qsbr_collector_t *shared_col);
void cddb_warm_store_destroy(cddb_warm_store_t *ws);
bool cddb_warm_store_publish_u32(
    cddb_warm_store_t *ws, const char *key, const uint32_t *vals, size_t len, size_t *raw_b, size_t *comp_b);
bool cddb_warm_store_publish_f64(
    cddb_warm_store_t *ws, const char *key, const double *vals, size_t len, size_t *raw_b, size_t *comp_b);
bool cddb_warm_store_get_u32_at(cddb_warm_store_t *ws, const char *key, size_t idx, uint32_t *out);
bool cddb_warm_store_decode_u32(cddb_warm_store_t *ws, const char *key, uint32_t **out, size_t *len);
bool cddb_warm_store_decode_f64(cddb_warm_store_t *ws, const char *key, double **out, size_t *len);
bool cddb_warm_store_remove(cddb_warm_store_t *ws, const char *key);
dc_cold_tier_stats_t cddb_warm_store_stats(cddb_warm_store_t *ws);
bool cddb_warm_read_handle_init(cddb_warm_read_handle_t *rh, cddb_warm_store_t *ws);
void cddb_warm_read_handle_destroy(cddb_warm_read_handle_t *rh);
bool cddb_warm_read_handle_get_u32_at(cddb_warm_read_handle_t *rh, const char *key, size_t idx, uint32_t *out);

typedef struct {
    cddb_table_t table;
    cddb_storage_t storage;
    cddb_fs_t *fs;
    bool owns_fs;
    cddb_wal_t *wal;
    cddb_cold_cache_t cold_cache;
    cddb_ttl_cache_t ttl_cache;
    cddb_warm_store_t warm_store;
    uint32_t partition_id;
} cddb_embedded_db_t;

typedef struct {
    cddb_embedded_db_t *db;
    dc_qsbr_participant_t part;
    uint32_t *scratch;
    size_t scap;
    bool valid;
} cddb_read_handle_t;

bool cddb_embedded_open(cddb_embedded_db_t *db, const char *dir, cddb_wal_mode_t mode, uint32_t ms);
bool cddb_embedded_open_memory(cddb_embedded_db_t *db, const char *dir, cddb_fs_t *fs, bool use_wal);
void cddb_embedded_destroy(cddb_embedded_db_t *db);
bool cddb_embedded_apply_batch(cddb_embedded_db_t *db, const cddb_write_cmd_t *cmds, size_t count);
bool cddb_embedded_insert_entity(cddb_embedded_db_t *db, const cddb_entity_t *e);
bool cddb_embedded_delete(cddb_embedded_db_t *db, uint64_t entity_id);
#define cddb_embedded_evict_cold(db, id, wp) cddb_table_evict_from_memory(&(db)->table, (id), (wp))
bool cddb_embedded_get_int(cddb_embedded_db_t *db, uint64_t eid, const char *attr, uint32_t *out);
bool cddb_embedded_get_entity(cddb_embedded_db_t *db, uint64_t eid, cddb_entity_t *out);
cddb_entity_arc_t *cddb_embedded_get_entity_tiered(cddb_embedded_db_t *db, uint64_t eid, dc_tls_handle_t *h);
bool cddb_embedded_get_entity_tiered_with(
    cddb_embedded_db_t *db, uint64_t eid, dc_tls_handle_t *h,
    void (*cb)(const cddb_entity_t *e, void *ctx), void *ctx);
bool cddb_embedded_insert_with_ttl(
    cddb_embedded_db_t *db, const cddb_entity_t *e, uint64_t ttl, uint64_t now, dc_tls_handle_t *h);
#define cddb_embedded_get_ttl(db, id, now, h) cddb_ttl_cache_get_live(&(db)->ttl_cache, (db)->partition_id, (id), (now), (h))
#define cddb_embedded_sweep_expired(db, now, h) cddb_ttl_cache_sweep_expired(&(db)->ttl_cache, (now), (h))
bool cddb_embedded_compress_u32_warm(cddb_embedded_db_t *db, const char *attr, size_t *raw_b, size_t *comp_b);
#define cddb_embedded_get_warm_u32_at(db, a, i, o) cddb_warm_store_get_u32_at(&(db)->warm_store, (a), (i), (o))
bool cddb_embedded_compact(cddb_embedded_db_t *db, size_t *out_live);
#define cddb_embedded_sync(db) cddb_wal_sync((db)->wal)
void cddb_embedded_execute_batch(
    cddb_embedded_db_t *db, const cddb_query_node_t *nodes, size_t count, cddb_query_cb cb, void *ctx);
bool cddb_embedded_query(
    cddb_embedded_db_t *db, const char *dsl, cddb_query_cb cb, void *ctx, cddb_parse_error_t *err);

bool cddb_read_handle_init(cddb_read_handle_t *rh, cddb_embedded_db_t *db);
void cddb_read_handle_destroy(cddb_read_handle_t *rh);
bool cddb_read_handle_get_int(cddb_read_handle_t *rh, uint64_t eid, const char *attr, uint32_t *out);
bool cddb_read_handle_get_str(
    cddb_read_handle_t *rh, uint64_t eid, const char *attr, void (*cb)(const char *s, void *ctx), void *ctx);
void cddb_read_handle_execute_batch(
    cddb_read_handle_t *rh, const cddb_query_node_t *nodes, size_t count, cddb_query_cb cb, void *ctx);

typedef struct cddb_partition_rt cddb_partition_rt_t;
typedef struct { cddb_partition_rt_t *rt; } cddb_partition_writer_t;
typedef struct {
    char *base_path;
    cddb_fs_t *fs;
    cddb_partition_rt_t **partitions;
    size_t num_partitions, cap_partitions;
    uint32_t next_partition_id;
    cddb_cold_cache_t cold_cache;
    bool cache_daemon_enabled;
} cddb_dispatcher_t;

bool cddb_dispatcher_init(cddb_dispatcher_t *d, const char *base_path, bool use_std, cddb_cache_config_t cfg);
void cddb_dispatcher_destroy(cddb_dispatcher_t *d);
bool cddb_dispatcher_register(
    cddb_dispatcher_t *d, const char *name, cddb_wal_mode_t mode, uint32_t ms, cddb_partition_writer_t *out);
bool cddb_writer_send(cddb_partition_writer_t w, const cddb_write_cmd_t *cmd);
bool cddb_writer_flush(cddb_partition_writer_t w);
cddb_signal_t *cddb_writer_flush_async(cddb_partition_writer_t w);
cddb_signal_t *cddb_writer_commit_async(cddb_partition_writer_t w, const cddb_write_cmd_t *cmd);
cddb_signal_t *cddb_writer_compact_async(cddb_partition_writer_t w);
void cddb_dispatcher_execute_batch(
    const cddb_dispatcher_t *d, const char *part, const cddb_query_node_t *nodes, size_t n, cddb_query_cb cb, void *ctx);

#ifdef __cplusplus
}
#endif
#endif
