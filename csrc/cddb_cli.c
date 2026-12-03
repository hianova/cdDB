#define _POSIX_C_SOURCE 200809L
#include "cddb.h"
#include <ctype.h>
#include <errno.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static const char HELP_TEXT[] =
    "cddb_cli (cdDB v5.0.0) \xE2\x80\x94 Hardware-affinity DOD columnar + WAL + CDCS storage CLI\n"
    "\n"
    "Usage:\n"
    "  cddb_cli --help | -h\n"
    "  cddb_cli selftest\n"
    "  cddb_cli crc32 <hex_bytes>\n"
    "  cddb_cli wal-encode <out_path> <count> [seed]\n"
    "  cddb_cli wal-decode <path>\n"
    "  cddb_cli snapshot-write <out_path> <rows> [seed]\n"
    "  cddb_cli snapshot-verify <path> [int_col_name]\n"
    "  cddb_cli column-query <rows> <thresh> [seed]\n";

static uint64_t next_rng(uint64_t *state) {
    uint64_t x = *state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *state = x;
    return x;
}

static bool parse_u64_arg(const char *s, uint64_t *out) {
    if (!s || !*s) return false;
    for (const char *p = s; *p; p++) if (!isdigit((unsigned char)*p)) return false;
    errno = 0;
    char *end = NULL;
    unsigned long long v = strtoull(s, &end, 10);
    if (errno != 0 || !end || *end != '\0') return false;
    *out = (uint64_t)v;
    return true;
}

static int hex_nibble(char c) {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return 10 + (c - 'a');
    if (c >= 'A' && c <= 'F') return 10 + (c - 'A');
    return -1;
}

static bool decode_hex(const char *s, uint8_t **out_buf, size_t *out_len) {
    size_t slen = strlen(s);
    if ((slen & 1u) != 0u) return false;
    size_t blen = slen / 2u;
    uint8_t *buf = blen ? (uint8_t *)malloc(blen) : NULL;
    if (blen && !buf) return false;
    for (size_t i = 0; i < blen; i++) {
        int hi = hex_nibble(s[i * 2u]);
        int lo = hex_nibble(s[i * 2u + 1u]);
        if (hi < 0 || lo < 0) { free(buf); return false; }
        buf[i] = (uint8_t)((hi << 4) | lo);
    }
    *out_buf = buf;
    *out_len = blen;
    return true;
}

static cddb_entity_t *build_synthetic_entities(size_t rows, uint64_t seed) {
    static const char *tags[4] = { "alpha", "beta", "gamma", "delta" };
    if (rows == 0u) return NULL;
    uint64_t rng = seed ? seed : 0x9E3779B97F4A7C15ULL;
    cddb_entity_t *arr = (cddb_entity_t *)calloc(rows, sizeof(cddb_entity_t));
    if (!arr) return NULL;
    for (size_t i = 0; i < rows; i++) {
        uint64_t r = next_rng(&rng);
        uint32_t score = (uint32_t)(r % 10000ULL);
        uint8_t le[4] = {
            (uint8_t)(score & 0xFFu), (uint8_t)((score >> 8) & 0xFFu),
            (uint8_t)((score >> 16) & 0xFFu), (uint8_t)((score >> 24) & 0xFFu)
        };
        cddb_entity_init(&arr[i], (uint64_t)i);
        if (!cddb_entity_set_int(&arr[i], "score", score) ||
            !cddb_entity_set_str(&arr[i], "tag", tags[r & 3u]) ||
            !cddb_entity_set_blob(&arr[i], "payload", le, 4u)) {
            for (size_t j = 0; j <= i; j++) cddb_entity_destroy(&arr[j]);
            free(arr);
            return NULL;
        }
    }
    return arr;
}

static int cmd_crc32(int argc, char **argv) {
    if (argc < 1) { fprintf(stderr, "error: usage: cddb_cli crc32 <hex_bytes>\n"); return 1; }
    uint8_t *raw = NULL;
    size_t len = 0u;
    if (!decode_hex(argv[0], &raw, &len)) { fprintf(stderr, "error: invalid hex string\n"); return 1; }
    uint32_t crc = cddb_crc32_ieee(raw, len);
    free(raw);
    printf("crc32=0x%08x len=%zu\n", crc, len);
    return 0;
}

static int cmd_wal_encode(int argc, char **argv) {
    if (argc < 2) { fprintf(stderr, "error: usage: cddb_cli wal-encode <out_path> <count> [seed]\n"); return 1; }
    uint64_t cnt64 = 0ULL, seed = 0x9E3779B97F4A7C15ULL;
    if (!parse_u64_arg(argv[1], &cnt64) || (argc >= 3 && !parse_u64_arg(argv[2], &seed))) {
        fprintf(stderr, "error: invalid integer argument\n"); return 1;
    }
    size_t count = (size_t)cnt64;
    cddb_entity_t *ents = build_synthetic_entities(count, seed);
    if (count > 0u && !ents) { fprintf(stderr, "error: allocation failed\n"); return 1; }
    cddb_buf_t raw, scratch;
    cddb_buf_init(&raw);
    cddb_buf_init(&scratch);
    bool ok = true;
    for (size_t i = 0; i < count && ok; i++) {
        scratch.len = 0u;
        cddb_write_cmd_t cmd = (i > 0u && (i % 11u) == 0u)
                             ? cddb_cmd_delete((uint64_t)(i - 1u))
                             : cddb_cmd_insert(&ents[i]);
        ok = cddb_write_cmd_encode(&cmd, &scratch) && cddb_encode_frame(scratch.data, scratch.len, &raw);
        cddb_write_cmd_destroy(&cmd);
    }
    for (size_t i = 0; i < count; i++) cddb_entity_destroy(&ents[i]);
    free(ents);
    cddb_buf_destroy(&scratch);
    cddb_fs_t *fs = cddb_std_fs_new();
    ok = ok && fs && fs->write_all(fs, argv[0], raw.data, raw.len);
    size_t total = raw.len;
    cddb_fs_destroy(fs);
    cddb_buf_destroy(&raw);
    if (!ok) { fprintf(stderr, "error: wal-encode failed\n"); return 1; }
    printf("encoded=%zu bytes=%zu\n", count, total);
    return 0;
}

static int cmd_wal_decode(int argc, char **argv) {
    if (argc < 1) { fprintf(stderr, "error: usage: cddb_cli wal-decode <path>\n"); return 1; }
    cddb_fs_t *fs = cddb_std_fs_new();
    cddb_buf_t raw;
    if (!fs || !fs->read_all(fs, argv[0], &raw)) {
        cddb_fs_destroy(fs);
        fprintf(stderr, "error: read %s failed\n", argv[0]);
        return 1;
    }
    cddb_slice_t *frames = NULL;
    size_t valid_end = 0u;
    size_t nf = cddb_decode_frames(raw.data, raw.len, &frames, &valid_end);
    size_t valid_cmds = 0u;
    for (size_t i = 0; i < nf; i++) {
        cddb_write_cmd_t cmd;
        if (cddb_write_cmd_decode(frames[i].ptr, frames[i].len, &cmd)) {
            valid_cmds++;
            cddb_write_cmd_destroy(&cmd);
        }
    }
    printf("frames=%zu valid_cmds=%zu valid_end=%zu total=%zu\n", nf, valid_cmds, valid_end, raw.len);
    free(frames);
    cddb_buf_destroy(&raw);
    cddb_fs_destroy(fs);
    return 0;
}

static int cmd_snapshot_write(int argc, char **argv) {
    if (argc < 2) { fprintf(stderr, "error: usage: cddb_cli snapshot-write <out_path> <rows> [seed]\n"); return 1; }
    uint64_t rows64 = 0ULL, seed = 0x9E3779B97F4A7C15ULL;
    if (!parse_u64_arg(argv[1], &rows64) || (argc >= 3 && !parse_u64_arg(argv[2], &seed))) {
        fprintf(stderr, "error: invalid integer argument\n"); return 1;
    }
    size_t rows = (size_t)rows64;
    cddb_table_t table;
    if (!cddb_table_init(&table, 8u)) return 1;
    bool ok = true;
    if (rows > 0u) {
        cddb_entity_t *ents = build_synthetic_entities(rows, seed);
        if (!ents) ok = false;
        if (ok) {
            cddb_write_cmd_t batch = cddb_cmd_batch_insert(ents, rows);
            ok = cddb_table_apply_batch(&table, &batch, 1u);
            cddb_write_cmd_destroy(&batch);
        }
        if (ents) { for (size_t i = 0; i < rows; i++) cddb_entity_destroy(&ents[i]); free(ents); }
    }
    if (ok && rows >= 14u) {
        size_t nd = (rows + 6u) / 7u;
        cddb_write_cmd_t *dels = (cddb_write_cmd_t *)calloc(nd, sizeof(cddb_write_cmd_t));
        if (!dels) ok = false;
        else {
            size_t di = 0u;
            for (size_t i = 0u; i < rows; i += 7u) dels[di++] = cddb_cmd_delete((uint64_t)i);
            ok = cddb_table_apply_batch(&table, dels, di);
            free(dels);
        }
    }
    size_t live = cddb_table_live_entities(&table);
    cddb_snapshot_writer_t writer;
    cddb_snapshot_writer_init(&writer);
    cddb_fs_t *fs = cddb_std_fs_new();
    ok = ok && fs && cddb_snapshot_writer_add_table(&writer, &table) &&
         cddb_snapshot_writer_write_to(&writer, fs, argv[0]);
    cddb_fs_destroy(fs);
    cddb_snapshot_writer_destroy(&writer);
    cddb_table_destroy(&table);
    if (!ok) { fprintf(stderr, "error: snapshot-write failed\n"); return 1; }
    printf("written live=%zu path=%s\n", live, argv[0]);
    return 0;
}

static int cmd_snapshot_verify(int argc, char **argv) {
    if (argc < 1) { fprintf(stderr, "error: usage: cddb_cli snapshot-verify <path> [int_col_name]\n"); return 1; }
    const char *col_name = (argc >= 2) ? argv[1] : "score";
    cddb_fs_t *fs = cddb_std_fs_new();
    cddb_cdcs_meta_t *meta = NULL;
    size_t nmeta = 0u, live = 0u;
    cddb_table_t table;
    cddb_col_t col;
    cddb_col_init(&col, CDDB_COL_U32);
    if (!fs || !cddb_table_init(&table, 8u)) {
        cddb_fs_destroy(fs); return 1;
    }
    bool ok = cddb_snapshot_read_directory(fs, argv[0], &meta, &nmeta) &&
              cddb_snapshot_load_into_table(fs, argv[0], &table, &live) &&
              cddb_snapshot_load_u32_column(fs, argv[0], col_name, &col);
    if (!ok) {
        cddb_col_destroy(&col);
        cddb_cdcs_meta_free(meta, nmeta);
        cddb_table_destroy(&table);
        cddb_fs_destroy(fs);
        fprintf(stderr, "error: snapshot verification failed\n");
        return 1;
    }
    cddb_agg_out_t ac = cddb_col_aggregate(&col, CDDB_AGG_COUNT);
    cddb_agg_out_t as = cddb_col_aggregate(&col, CDDB_AGG_SUM);
    cddb_agg_out_t amn = cddb_col_aggregate(&col, CDDB_AGG_MIN);
    cddb_agg_out_t amx = cddb_col_aggregate(&col, CDDB_AGG_MAX);
    cddb_agg_out_t aav = cddb_col_aggregate(&col, CDDB_AGG_AVG);
    printf("ok live=%zu cols=%zu count=%zu sum=%" PRIu64 " min=%u max=%u avg=%.6f\n",
           live, nmeta, ac.count, as.present ? as.sum : (uint64_t)0,
           amn.present ? amn.min_val : 0u, amx.present ? amx.max_val : 0u,
           aav.present ? aav.avg : 0.0);
    cddb_col_destroy(&col);
    cddb_cdcs_meta_free(meta, nmeta);
    cddb_table_destroy(&table);
    cddb_fs_destroy(fs);
    return 0;
}

static int cmd_column_query(int argc, char **argv) {
    if (argc < 2) { fprintf(stderr, "error: usage: cddb_cli column-query <rows> <thresh> [seed]\n"); return 1; }
    uint64_t rows64 = 0ULL, thresh64 = 0ULL, seed = 0x9E3779B97F4A7C15ULL;
    if (!parse_u64_arg(argv[0], &rows64) || !parse_u64_arg(argv[1], &thresh64) || thresh64 > UINT32_MAX ||
        (argc >= 3 && !parse_u64_arg(argv[2], &seed))) {
        fprintf(stderr, "error: invalid integer argument\n"); return 1;
    }
    size_t rows = (size_t)rows64;
    uint32_t thresh = (uint32_t)thresh64;
    static const char *tags[4] = { "alpha", "beta", "gamma", "delta" };
    uint64_t rng = seed ? seed : 0x9E3779B97F4A7C15ULL;

    cddb_col_t col;
    cddb_dict_col_t dict;
    if (!cddb_col_init_with_capacity(&col, CDDB_COL_U32, rows)) return 1;
    cddb_dict_col_init(&dict, rows, 4u);
    uint32_t *dense = rows ? (uint32_t *)malloc(rows * sizeof(uint32_t)) : NULL;
    if (rows && !dense) { cddb_col_destroy(&col); cddb_dict_col_destroy(&dict); return 1; }
    size_t dense_len = 0u;

    for (size_t i = 0; i < rows; i++) {
        uint64_t r = next_rng(&rng);
        uint32_t v = (uint32_t)(r % 10000ULL);
        const char *tag = tags[r & 3u];
        (void)cddb_col_set_u32(&col, i, v);
        (void)cddb_dict_col_set(&dict, i, tag);
        if ((i % 8u) == 0u) {
            (void)cddb_col_clear_slot(&col, i);
            (void)cddb_dict_col_clear_slot(&dict, i);
        } else {
            dense[dense_len++] = v;
        }
    }

    size_t count_gt = cddb_col_count_cmp(&col, DC_CMP_GT, thresh);
    uint64_t sum_gt = cddb_col_sum_cmp(&col, DC_CMP_GT, thresh);
    size_t count_alpha = cddb_dict_col_count_eq(&dict, "alpha");
    cddb_agg_out_t ac = cddb_col_aggregate(&col, CDDB_AGG_COUNT);
    cddb_agg_out_t as = cddb_col_aggregate(&col, CDDB_AGG_SUM);
    cddb_agg_out_t amn = cddb_col_aggregate(&col, CDDB_AGG_MIN);
    cddb_agg_out_t amx = cddb_col_aggregate(&col, CDDB_AGG_MAX);

    char qbuf[128];
    snprintf(qbuf, sizeof(qbuf), "COUNT score > %u; SUM score > %u", thresh, thresh);
    cddb_parsed_query_t pq;
    cddb_parse_error_t perr;
    if (!cddb_parse_query(qbuf, &pq, &perr)) {
        free(dense); cddb_col_destroy(&col); cddb_dict_col_destroy(&dict);
        fprintf(stderr, "error: parse_query failed\n"); return 1;
    }

    cddb_warm_store_t warm;
    bool warm_ok = false;
    if (cddb_warm_store_init(&warm, NULL)) {
        uint32_t *dec = NULL;
        size_t dlen = 0u;
        if (cddb_warm_store_publish_u32(&warm, "dense", dense, dense_len, NULL, NULL) &&
            cddb_warm_store_decode_u32(&warm, "dense", &dec, &dlen) &&
            dlen == dense_len &&
            (dense_len == 0u || memcmp(dec, dense, dense_len * sizeof(uint32_t)) == 0)) {
            warm_ok = true;
        }
        free(dec);
        cddb_warm_store_destroy(&warm);
    }

    printf("valid=%zu sum=%" PRIu64 " min=%u max=%u count_gt=%zu sum_gt=%" PRIu64 " alpha=%zu dsl_nodes=%zu warm_ok=%s\n",
           ac.count, as.present ? as.sum : (uint64_t)0,
           amn.present ? amn.min_val : 0u, amx.present ? amx.max_val : 0u,
           count_gt, sum_gt, count_alpha, pq.len, warm_ok ? "true" : "false");

    cddb_parsed_query_destroy(&pq);
    free(dense);
    cddb_col_destroy(&col);
    cddb_dict_col_destroy(&dict);
    return 0;
}

static int cmd_selftest(void) {
    uint32_t c = cddb_crc32_ieee("123456789", 9u);
    if (c != 0xCBF43926u) { fprintf(stderr, "error: crc32 standard vector mismatch\n"); return 1; }
    cddb_entity_t *ents = build_synthetic_entities(64u, 0xCAFEBABE00000001ULL);
    if (!ents) return 1;
    cddb_buf_t raw, scratch;
    cddb_buf_init(&raw);
    cddb_buf_init(&scratch);
    for (size_t i = 0; i < 64u; i++) {
        scratch.len = 0u;
        cddb_write_cmd_t cmd = cddb_cmd_insert(&ents[i]);
        (void)cddb_write_cmd_encode(&cmd, &scratch);
        (void)cddb_encode_frame(scratch.data, scratch.len, &raw);
        cddb_write_cmd_destroy(&cmd);
        cddb_entity_destroy(&ents[i]);
    }
    free(ents);
    cddb_buf_destroy(&scratch);
    cddb_slice_t *frames = NULL;
    size_t valid_end = 0u;
    size_t nf = cddb_decode_frames(raw.data, raw.len, &frames, &valid_end);
    bool ok = (nf == 64u && valid_end == raw.len);
    free(frames);
    cddb_buf_destroy(&raw);
    if (!ok) { fprintf(stderr, "error: selftest WAL roundtrip mismatch\n"); return 1; }
    printf("selftest ok crc32=0x%08x frames=%zu\n", c, nf);
    return 0;
}

int main(int argc, char **argv) {
    if (argc < 2 || strcmp(argv[1], "--help") == 0 || strcmp(argv[1], "-h") == 0 || strcmp(argv[1], "help") == 0) {
        fputs(HELP_TEXT, stdout);
        return 0;
    }
    const char *cmd = argv[1];
    if (strcmp(cmd, "selftest") == 0) return cmd_selftest();
    if (strcmp(cmd, "crc32") == 0) return cmd_crc32(argc - 2, argv + 2);
    if (strcmp(cmd, "wal-encode") == 0) return cmd_wal_encode(argc - 2, argv + 2);
    if (strcmp(cmd, "wal-decode") == 0) return cmd_wal_decode(argc - 2, argv + 2);
    if (strcmp(cmd, "snapshot-write") == 0) return cmd_snapshot_write(argc - 2, argv + 2);
    if (strcmp(cmd, "snapshot-verify") == 0) return cmd_snapshot_verify(argc - 2, argv + 2);
    if (strcmp(cmd, "column-query") == 0) return cmd_column_query(argc - 2, argv + 2);
    fprintf(stderr, "error: unknown subcommand: %s\n", cmd);
    return 1;
}
