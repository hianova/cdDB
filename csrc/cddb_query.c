#define _POSIX_C_SOURCE 200809L
#include "cddb.h"
#include <ctype.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int ci_eq_n(const char *a, const char *b, size_t n) {
    for (size_t i = 0; i < n; i++) {
        if (tolower((unsigned char)a[i]) != tolower((unsigned char)b[i])) return 0;
    }
    return 1;
}

static int ci_eq(const char *a, const char *b) {
    size_t la = strlen(a), lb = strlen(b);
    return la == lb && ci_eq_n(a, b, la);
}

static char *trim_span(char *s) {
    while (*s && isspace((unsigned char)*s)) s++;
    size_t n = strlen(s);
    while (n > 0u && isspace((unsigned char)s[n - 1u])) s[--n] = '\0';
    return s;
}

static char *unquote_span(char *s) {
    size_t n = strlen(s);
    if (n >= 2u && ((s[0] == '"' && s[n - 1u] == '"') || (s[0] == '\'' && s[n - 1u] == '\''))) {
        s[n - 1u] = '\0';
        return s + 1;
    }
    return s;
}

static bool parse_u64_strict(const char *s, uint64_t *out) {
    if (!s || !*s) return false;
    for (const char *p = s; *p; p++) if (!isdigit((unsigned char)*p)) return false;
    errno = 0;
    char *end = NULL;
    unsigned long long v = strtoull(s, &end, 10);
    if (errno != 0 || !end || *end != '\0') return false;
    *out = (uint64_t)v;
    return true;
}

static bool parse_u32_strict(const char *s, uint32_t *out) {
    uint64_t v = 0ULL;
    if (!parse_u64_strict(s, &v) || v > UINT32_MAX) return false;
    *out = (uint32_t)v;
    return true;
}

static bool set_parse_err(cddb_parse_error_t *err, size_t line, const char *msg) {
    if (err) {
        err->line = line;
        snprintf(err->message, sizeof(err->message), "%s", msg);
    }
    return false;
}

static char *next_ws_tok(char **cur) {
    char *s = *cur;
    while (*s && isspace((unsigned char)*s)) s++;
    if (!*s) { *cur = s; return NULL; }
    char *start = s;
    while (*s && !isspace((unsigned char)*s)) s++;
    if (*s) *s++ = '\0';
    *cur = s;
    return start;
}

static bool split_pred(char *rest, const char **out_attr, dc_cmp_op_t *out_op, uint32_t *out_val) {
    static const struct { const char *sym; dc_cmp_op_t op; } ops[] = {
        { ">=", DC_CMP_GE }, { "<=", DC_CMP_LE }, { "==", DC_CMP_EQ },
        { ">",  DC_CMP_GT }, { "<",  DC_CMP_LT }, { "=",  DC_CMP_EQ }
    };
    for (size_t i = 0; i < sizeof(ops) / sizeof(ops[0]); i++) {
        char *hit = strstr(rest, ops[i].sym);
        if (hit) {
            *hit = '\0';
            char *rhs = hit + strlen(ops[i].sym);
            char *attr = unquote_span(trim_span(rest));
            rhs = trim_span(rhs);
            size_t rl = strlen(rhs);
            while (rl > 0u && rhs[rl - 1u] == ';') rhs[--rl] = '\0';
            rhs = trim_span(rhs);
            uint32_t val = 0u;
            if (*attr && parse_u32_strict(rhs, &val)) {
                *out_attr = attr;
                *out_op = ops[i].op;
                *out_val = val;
                return true;
            }
            return false;
        }
    }
    return false;
}

static bool push_qnode(cddb_parsed_query_t *q, cddb_query_node_t n) {
    if (q->len == q->cap) {
        size_t ncap = q->cap ? q->cap * 2u : 8u;
        cddb_query_node_t *nn = (cddb_query_node_t *)realloc(q->nodes, ncap * sizeof(cddb_query_node_t));
        if (!nn) return false;
        q->nodes = nn;
        q->cap = ncap;
    }
    q->nodes[q->len++] = n;
    return true;
}

bool cddb_parse_query(const char *input, cddb_parsed_query_t *out, cddb_parse_error_t *err) {
    if (!input || !out) return set_parse_err(err, 0u, "null query input");
    memset(out, 0, sizeof(*out));
    size_t in_len = strlen(input);
    out->arena = (char *)malloc(in_len + 1u);
    if (!out->arena) return set_parse_err(err, 0u, "out of memory");
    memcpy(out->arena, input, in_len + 1u);

    size_t line_no = 0u;
    char *p = out->arena;
    while (p) {
        line_no++;
        char *nl = strchr(p, '\n');
        char *line = p;
        if (nl) { *nl = '\0'; p = nl + 1; } else { p = NULL; }
        size_t ll = strlen(line);
        if (ll > 0u && line[ll - 1u] == '\r') line[ll - 1u] = '\0';

        char *hash = strchr(line, '#');
        if (hash) *hash = '\0';
        char *dash = strstr(line, "--");
        if (dash) *dash = '\0';

        char *stmt_cur = line;
        while (stmt_cur) {
            char *semi = strchr(stmt_cur, ';');
            char *raw_stmt = stmt_cur;
            if (semi) { *semi = '\0'; stmt_cur = semi + 1; } else { stmt_cur = NULL; }
            char *stmt = trim_span(raw_stmt);
            if (!*stmt) continue;

            char *cur = stmt;
            char *kw = next_ws_tok(&cur);
            char *rest = trim_span(cur);
            cddb_query_node_t node;
            memset(&node, 0, sizeof(node));

            if (ci_eq(kw, "GET")) {
                char *first = next_ws_tok(&rest);
                if (!first) { cddb_parsed_query_destroy(out); return set_parse_err(err, line_no, "expected GET target"); }
                char *dot = strchr(first, '.');
                const char *id_s = first, *attr_s = NULL;
                if (dot) {
                    *dot = '\0';
                    attr_s = unquote_span(dot + 1);
                } else {
                    char *sec = next_ws_tok(&rest);
                    if (!sec) { cddb_parsed_query_destroy(out); return set_parse_err(err, line_no, "expected attribute name in GET"); }
                    attr_s = unquote_span(sec);
                }
                if (next_ws_tok(&rest)) { cddb_parsed_query_destroy(out); return set_parse_err(err, line_no, "unexpected trailing token in GET"); }
                if (!parse_u64_strict(id_s, &node.entity_id)) { cddb_parsed_query_destroy(out); return set_parse_err(err, line_no, "invalid entity_id in GET"); }
                if (!*attr_s) { cddb_parsed_query_destroy(out); return set_parse_err(err, line_no, "empty attribute name in GET"); }
                node.kind = CDDB_Q_GET;
                node.attr = attr_s;
            } else if (ci_eq(kw, "LINK")) {
                char *arrow = strstr(rest, "->");
                if (!arrow) { cddb_parsed_query_destroy(out); return set_parse_err(err, line_no, "expected '->' in LINK"); }
                *arrow = '\0';
                char *lhs = rest, *rhs = arrow + 2;
                char *first = next_ws_tok(&lhs);
                if (!first) { cddb_parsed_query_destroy(out); return set_parse_err(err, line_no, "expected source in LINK"); }
                char *dot = strchr(first, '.');
                const char *id_s = first, *lattr = NULL;
                if (dot) { *dot = '\0'; lattr = unquote_span(dot + 1); }
                else {
                    char *sec = next_ws_tok(&lhs);
                    if (!sec) { cddb_parsed_query_destroy(out); return set_parse_err(err, line_no, "expected link_attr in LINK"); }
                    lattr = unquote_span(sec);
                }
                if (next_ws_tok(&lhs)) { cddb_parsed_query_destroy(out); return set_parse_err(err, line_no, "unexpected token before '->' in LINK"); }
                if (!parse_u64_strict(id_s, &node.entity_id)) { cddb_parsed_query_destroy(out); return set_parse_err(err, line_no, "invalid entity_id in LINK"); }
                char *tattr = next_ws_tok(&rhs);
                if (!tattr || !*(tattr = unquote_span(tattr))) { cddb_parsed_query_destroy(out); return set_parse_err(err, line_no, "expected target_attr after '->' in LINK"); }
                if (next_ws_tok(&rhs)) { cddb_parsed_query_destroy(out); return set_parse_err(err, line_no, "unexpected trailing token in LINK"); }
                node.kind = CDDB_Q_LINK;
                node.attr = lattr;
                node.target_attr = tattr;
            } else if (ci_eq(kw, "RANGE")) {
                char *first = next_ws_tok(&rest);
                if (!first) { cddb_parsed_query_destroy(out); return set_parse_err(err, line_no, "expected start in RANGE"); }
                char *dots = strstr(first, "..");
                const char *start_s = first, *len_s = NULL, *attr_s = NULL;
                if (dots) {
                    *dots = '\0';
                    len_s = dots + 2;
                    char *a = next_ws_tok(&rest);
                    if (!a) { cddb_parsed_query_destroy(out); return set_parse_err(err, line_no, "expected attr in RANGE"); }
                    attr_s = unquote_span(a);
                } else {
                    len_s = next_ws_tok(&rest);
                    if (!len_s) { cddb_parsed_query_destroy(out); return set_parse_err(err, line_no, "expected len in RANGE"); }
                    char *a = next_ws_tok(&rest);
                    if (!a) { cddb_parsed_query_destroy(out); return set_parse_err(err, line_no, "expected attr in RANGE"); }
                    attr_s = unquote_span(a);
                }
                if (next_ws_tok(&rest)) { cddb_parsed_query_destroy(out); return set_parse_err(err, line_no, "unexpected trailing token in RANGE"); }
                uint64_t rlen = 0ULL;
                if (!parse_u64_strict(start_s, &node.entity_id) || !parse_u64_strict(len_s, &rlen)) {
                    cddb_parsed_query_destroy(out); return set_parse_err(err, line_no, "invalid integer in RANGE");
                }
                if (!*attr_s) { cddb_parsed_query_destroy(out); return set_parse_err(err, line_no, "empty attribute name in RANGE"); }
                node.kind = CDDB_Q_RANGE;
                node.len = (size_t)rlen;
                node.attr = attr_s;
            } else if (ci_eq(kw, "SCAN")) {
                char *a = next_ws_tok(&rest);
                if (!a || !*(a = unquote_span(a))) { cddb_parsed_query_destroy(out); return set_parse_err(err, line_no, "expected attribute in SCAN"); }
                if (next_ws_tok(&rest)) { cddb_parsed_query_destroy(out); return set_parse_err(err, line_no, "unexpected trailing token in SCAN"); }
                node.kind = CDDB_Q_SCAN;
                node.attr = a;
            } else if (ci_eq(kw, "COUNT") || ci_eq(kw, "SUM") || ci_eq(kw, "FILTER")) {
                if (!split_pred(rest, &node.attr, &node.cmp_op, &node.threshold)) {
                    cddb_parsed_query_destroy(out); return set_parse_err(err, line_no, "invalid predicate");
                }
                node.kind = ci_eq(kw, "COUNT") ? CDDB_Q_COUNT_CMP
                          : ci_eq(kw, "SUM")   ? CDDB_Q_SUM_CMP : CDDB_Q_FILTER_CMP;
            } else if (ci_eq(kw, "AGG")) {
                char *a = next_ws_tok(&rest);
                if (!a || !*(a = unquote_span(a))) { cddb_parsed_query_destroy(out); return set_parse_err(err, line_no, "expected attribute in AGG"); }
                char *op_tok = next_ws_tok(&rest);
                if (!op_tok) { cddb_parsed_query_destroy(out); return set_parse_err(err, line_no, "expected op in AGG"); }
                if (next_ws_tok(&rest)) { cddb_parsed_query_destroy(out); return set_parse_err(err, line_no, "unexpected trailing token in AGG"); }
                node.kind = CDDB_Q_AGGREGATE;
                node.attr = a;
                if (ci_eq(op_tok, "SUM")) node.agg_op = CDDB_AGG_SUM;
                else if (ci_eq(op_tok, "AVG")) node.agg_op = CDDB_AGG_AVG;
                else if (ci_eq(op_tok, "MIN")) node.agg_op = CDDB_AGG_MIN;
                else if (ci_eq(op_tok, "MAX")) node.agg_op = CDDB_AGG_MAX;
                else if (ci_eq(op_tok, "COUNT")) node.agg_op = CDDB_AGG_COUNT;
                else { cddb_parsed_query_destroy(out); return set_parse_err(err, line_no, "unknown AGG operator"); }
            } else {
                cddb_parsed_query_destroy(out);
                return set_parse_err(err, line_no, "unknown query command");
            }
            if (!push_qnode(out, node)) {
                cddb_parsed_query_destroy(out);
                return set_parse_err(err, line_no, "out of memory");
            }
        }
    }
    return true;
}

void cddb_parsed_query_destroy(cddb_parsed_query_t *q) {
    if (!q) return;
    free(q->nodes);
    free(q->arena);
    memset(q, 0, sizeof(*q));
}

static void emit_cell_at(
    const cddb_table_snap_t *snap, const dc_qsbr_guard_t *g,
    size_t row, const char *attr, cddb_query_cb cb, void *ctx) {
    cddb_query_result_t r;
    memset(&r, 0, sizeof(r));
    const cddb_col_t *ic = cddb_snap_find_col(snap, CDDB_COL_U32, attr, g);
    if (ic) {
        const uint32_t *v = cddb_col_get_u32(ic, row);
        if (v) { r.kind = CDDB_RES_INT; r.int_val = *v; }
        cb(&r, ctx); return;
    }
    const cddb_col_t *sc = cddb_snap_find_col(snap, CDDB_COL_STR, attr, g);
    if (sc) {
        const char *v = cddb_col_get_str(sc, row);
        if (v) { r.kind = CDDB_RES_STR; r.str_val = v; }
        cb(&r, ctx); return;
    }
    const cddb_col_t *bc = cddb_snap_find_col(snap, CDDB_COL_BLOB, attr, g);
    if (bc) {
        const cddb_blob_t *v = cddb_col_get_blob(bc, row);
        if (v) { r.kind = CDDB_RES_BLOB; r.blob_val = v->ptr; r.blob_len = v->len; }
        cb(&r, ctx); return;
    }
    cb(&r, ctx);
}

void cddb_query_execute(
    const dc_qsbr_guard_t *g,
    const cddb_table_t *table,
    uint32_t **scratch_u32,
    size_t *scratch_cap,
    const cddb_query_node_t *nodes,
    size_t num_nodes,
    cddb_query_cb cb,
    void *ctx) {
    if (!g || !table || !cb) return;
    const cddb_table_snap_t *snap = cddb_table_load_snap(table, g);
    if (!snap) return;

    for (size_t i = 0; i < num_nodes; i++) {
        const cddb_query_node_t *n = &nodes[i];
        cddb_query_result_t r;
        memset(&r, 0, sizeof(r));

        if (n->kind == CDDB_Q_GET) {
            uint64_t row = 0ULL;
            if (cddb_sharded_idx_get(&snap->entity_to_row, n->entity_id, &row, NULL)) {
                emit_cell_at(snap, g, (size_t)row, n->attr, cb, ctx);
            } else {
                cb(&r, ctx);
            }
        } else if (n->kind == CDDB_Q_LINK) {
            uint64_t row = 0ULL, trow = 0ULL;
            const cddb_col_t *lc = cddb_snap_find_col(snap, CDDB_COL_U32, n->attr, g);
            const uint32_t *tid = (lc && cddb_sharded_idx_get(&snap->entity_to_row, n->entity_id, &row, NULL))
                                ? cddb_col_get_u32(lc, (size_t)row) : NULL;
            if (tid && cddb_sharded_idx_get(&snap->entity_to_row, (uint64_t)*tid, &trow, NULL)) {
                emit_cell_at(snap, g, (size_t)trow, n->target_attr, cb, ctx);
            } else {
                cb(&r, ctx);
            }
        } else if (n->kind == CDDB_Q_RANGE) {
            const cddb_col_t *ic = cddb_snap_find_col(snap, CDDB_COL_U32, n->attr, g);
            if (!ic) { cb(&r, ctx); continue; }
            size_t cnt = 0u;
            if (n->len > *scratch_cap) {
                uint32_t *nb = (uint32_t *)realloc(*scratch_u32, n->len * sizeof(uint32_t));
                if (!nb) { cb(&r, ctx); continue; }
                *scratch_u32 = nb;
                *scratch_cap = n->len;
            }
            for (size_t off = 0u; off < n->len; off++) {
                uint64_t eid = n->entity_id + (uint64_t)off;
                uint64_t row = 0ULL;
                if (cddb_sharded_idx_get(&snap->entity_to_row, eid, &row, NULL)) {
                    const uint32_t *v = cddb_col_get_u32(ic, (size_t)row);
                    if (v) (*scratch_u32)[cnt++] = *v;
                }
            }
            if (cnt > 0u) { r.kind = CDDB_RES_INT_LIST; r.int_list = *scratch_u32; r.list_len = cnt; }
            cb(&r, ctx);
        } else if (n->kind == CDDB_Q_SCAN) {
            const cddb_col_t *ic = cddb_snap_find_col(snap, CDDB_COL_U32, n->attr, g);
            if (ic) {
                uint32_t *vals = NULL;
                size_t cnt = cddb_col_collect_valid_u32(ic, &vals);
                r.kind = CDDB_RES_INT_LIST; r.int_list = vals; r.list_len = cnt;
                cb(&r, ctx);
                free(vals);
            } else {
                cb(&r, ctx);
            }
        } else {
            const cddb_col_t *ic = cddb_snap_find_col(snap, CDDB_COL_U32, n->attr, g);
            if (!ic) { cb(&r, ctx); continue; }
            if (n->kind == CDDB_Q_FILTER_CMP) {
                size_t w = cddb_col_filter_cmp(ic, n->cmp_op, n->threshold, scratch_u32, scratch_cap);
                r.kind = CDDB_RES_INT_LIST; r.int_list = *scratch_u32; r.list_len = w;
            } else if (n->kind == CDDB_Q_COUNT_CMP) {
                r.kind = CDDB_RES_COUNT;
                r.count_val = cddb_col_count_cmp(ic, n->cmp_op, n->threshold);
            } else if (n->kind == CDDB_Q_SUM_CMP) {
                r.kind = CDDB_RES_INT_SUM;
                r.sum_val = cddb_col_sum_cmp(ic, n->cmp_op, n->threshold);
            } else if (n->kind == CDDB_Q_AGGREGATE) {
                cddb_agg_out_t agg = cddb_col_aggregate(ic, n->agg_op);
                if (agg.present) {
                    if (n->agg_op == CDDB_AGG_SUM) { r.kind = CDDB_RES_INT_SUM; r.sum_val = agg.sum; }
                    else if (n->agg_op == CDDB_AGG_AVG) { r.kind = CDDB_RES_INT_AVG; r.avg_val = agg.avg; }
                    else if (n->agg_op == CDDB_AGG_MIN) { r.kind = CDDB_RES_INT_MIN; r.int_val = agg.min_val; }
                    else if (n->agg_op == CDDB_AGG_MAX) { r.kind = CDDB_RES_INT_MAX; r.int_val = agg.max_val; }
                    else { r.kind = CDDB_RES_COUNT; r.count_val = agg.count; }
                }
            }
            cb(&r, ctx);
        }
    }
}
