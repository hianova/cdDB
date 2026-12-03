#define _POSIX_C_SOURCE 200809L
#include "cddb.h"
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>

static char *io_strdup(const char *s) {
    size_t n = strlen(s);
    char *out = (char *)malloc(n + 1u);
    if (!out) return NULL;
    memcpy(out, s, n + 1u);
    return out;
}

static char *io_join_path(const char *dir, const char *leaf) {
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
 * MemoryFs & StdFs
 * ========================================================================= */
typedef struct {
    char *path;
    cddb_buf_t data;
} mem_file_t;

typedef struct {
    dc_spin_mutex_t lock;
    mem_file_t *files;
    size_t len;
    size_t cap;
} mem_fs_impl_t;

static ssize_t mem_find_file(const mem_fs_impl_t *m, const char *path) {
    for (size_t i = 0; i < m->len; i++) {
        if (strcmp(m->files[i].path, path) == 0) return (ssize_t)i;
    }
    return -1;
}

static bool mem_mkdir(cddb_fs_t *fs, const char *path) { (void)fs; (void)path; return true; }

static bool mem_read_all(cddb_fs_t *fs, const char *path, cddb_buf_t *out) {
    mem_fs_impl_t *m = (mem_fs_impl_t *)fs->impl;
    cddb_buf_init(out);
    dc_spin_mutex_lock(&m->lock);
    ssize_t idx = mem_find_file(m, path);
    bool ok = (idx >= 0) && cddb_buf_push_bytes(out, m->files[idx].data.data, m->files[idx].data.len);
    dc_spin_mutex_unlock(&m->lock);
    return ok;
}

static bool mem_read_range(cddb_fs_t *fs, const char *path, uint64_t offset, size_t len, cddb_buf_t *out) {
    mem_fs_impl_t *m = (mem_fs_impl_t *)fs->impl;
    cddb_buf_init(out);
    dc_spin_mutex_lock(&m->lock);
    ssize_t idx = mem_find_file(m, path);
    bool ok = false;
    if (idx >= 0) {
        const cddb_buf_t *f = &m->files[idx].data;
        if (offset <= f->len && len <= f->len - (size_t)offset) {
            ok = cddb_buf_push_bytes(out, f->data + (size_t)offset, len);
        }
    }
    dc_spin_mutex_unlock(&m->lock);
    return ok;
}

static mem_file_t *mem_get_or_create(mem_fs_impl_t *m, const char *path) {
    ssize_t idx = mem_find_file(m, path);
    if (idx >= 0) return &m->files[idx];
    if (m->len == m->cap) {
        size_t ncap = m->cap ? m->cap * 2u : 8u;
        mem_file_t *nf = (mem_file_t *)realloc(m->files, ncap * sizeof(mem_file_t));
        if (!nf) return NULL;
        m->files = nf;
        m->cap = ncap;
    }
    char *p = io_strdup(path);
    if (!p) return NULL;
    m->files[m->len].path = p;
    cddb_buf_init(&m->files[m->len].data);
    return &m->files[m->len++];
}

static bool mem_write_all(cddb_fs_t *fs, const char *path, const void *data, size_t len) {
    mem_fs_impl_t *m = (mem_fs_impl_t *)fs->impl;
    dc_spin_mutex_lock(&m->lock);
    mem_file_t *f = mem_get_or_create(m, path);
    bool ok = false;
    if (f) {
        f->data.len = 0u;
        ok = cddb_buf_push_bytes(&f->data, data, len);
    }
    dc_spin_mutex_unlock(&m->lock);
    return ok;
}

static bool mem_append_all(cddb_fs_t *fs, const char *path, const void *data, size_t len, uint64_t *out_off) {
    mem_fs_impl_t *m = (mem_fs_impl_t *)fs->impl;
    dc_spin_mutex_lock(&m->lock);
    mem_file_t *f = mem_get_or_create(m, path);
    bool ok = false;
    if (f) {
        if (out_off) *out_off = (uint64_t)f->data.len;
        ok = cddb_buf_push_bytes(&f->data, data, len);
    }
    dc_spin_mutex_unlock(&m->lock);
    return ok;
}

static bool mem_truncate(cddb_fs_t *fs, const char *path, uint64_t new_len) {
    mem_fs_impl_t *m = (mem_fs_impl_t *)fs->impl;
    dc_spin_mutex_lock(&m->lock);
    ssize_t idx = mem_find_file(m, path);
    if (idx >= 0 && new_len < m->files[idx].data.len) m->files[idx].data.len = (size_t)new_len;
    dc_spin_mutex_unlock(&m->lock);
    return true;
}

static bool mem_rename(cddb_fs_t *fs, const char *from, const char *to) {
    mem_fs_impl_t *m = (mem_fs_impl_t *)fs->impl;
    dc_spin_mutex_lock(&m->lock);
    ssize_t fi = mem_find_file(m, from);
    if (fi < 0) { dc_spin_mutex_unlock(&m->lock); return false; }
    cddb_buf_t moved = m->files[fi].data;
    free(m->files[fi].path);
    m->files[fi] = m->files[--m->len];
    mem_file_t *dst = mem_get_or_create(m, to);
    if (!dst) { cddb_buf_destroy(&moved); dc_spin_mutex_unlock(&m->lock); return false; }
    cddb_buf_destroy(&dst->data);
    dst->data = moved;
    dc_spin_mutex_unlock(&m->lock);
    return true;
}

static bool mem_exists(cddb_fs_t *fs, const char *path) {
    mem_fs_impl_t *m = (mem_fs_impl_t *)fs->impl;
    dc_spin_mutex_lock(&m->lock);
    bool ex = mem_find_file(m, path) >= 0;
    dc_spin_mutex_unlock(&m->lock);
    return ex;
}

static void mem_destroy(cddb_fs_t *fs) {
    mem_fs_impl_t *m = (mem_fs_impl_t *)fs->impl;
    for (size_t i = 0; i < m->len; i++) {
        free(m->files[i].path);
        cddb_buf_destroy(&m->files[i].data);
    }
    free(m->files);
    free(m);
    free(fs);
}

cddb_fs_t *cddb_memory_fs_new(void) {
    cddb_fs_t *fs = (cddb_fs_t *)calloc(1u, sizeof(cddb_fs_t));
    mem_fs_impl_t *m = (mem_fs_impl_t *)calloc(1u, sizeof(mem_fs_impl_t));
    if (!fs || !m) { free(fs); free(m); return NULL; }
    dc_spin_mutex_init(&m->lock);
    fs->is_std = false;
    fs->impl = m;
    fs->create_dir_all = mem_mkdir;
    fs->read_all = mem_read_all;
    fs->read_range = mem_read_range;
    fs->write_all = mem_write_all;
    fs->append_all = mem_append_all;
    fs->truncate_file = mem_truncate;
    fs->rename_file = mem_rename;
    fs->exists = mem_exists;
    fs->destroy = mem_destroy;
    return fs;
}

static bool std_mkdir(cddb_fs_t *fs, const char *path) {
    (void)fs;
    char *copy = io_strdup(path);
    if (!copy) return false;
    size_t len = strlen(copy);
    for (size_t i = 1u; i <= len; i++) {
        if (copy[i] == '/' || copy[i] == '\0') {
            char saved = copy[i];
            copy[i] = '\0';
            if (copy[0] && mkdir(copy, 0755) != 0 && errno != EEXIST) {
                free(copy);
                return false;
            }
            copy[i] = saved;
        }
    }
    free(copy);
    return true;
}

static bool std_read_all(cddb_fs_t *fs, const char *path, cddb_buf_t *out) {
    (void)fs;
    cddb_buf_init(out);
    int fd = open(path, O_RDONLY);
    if (fd < 0) return false;
    struct stat st;
    if (fstat(fd, &st) != 0 || st.st_size < 0) { close(fd); return false; }
    size_t sz = (size_t)st.st_size;
    if (sz > 0u) {
        if (!cddb_buf_reserve(out, sz)) { close(fd); return false; }
        size_t got = 0u;
        while (got < sz) {
            ssize_t r = read(fd, out->data + got, sz - got);
            if (r <= 0) { close(fd); cddb_buf_destroy(out); return false; }
            got += (size_t)r;
        }
        out->len = sz;
    }
    close(fd);
    return true;
}

static bool std_read_range(cddb_fs_t *fs, const char *path, uint64_t offset, size_t len, cddb_buf_t *out) {
    (void)fs;
    cddb_buf_init(out);
    int fd = open(path, O_RDONLY);
    if (fd < 0) return false;
    if (len > 0u) {
        if (!cddb_buf_reserve(out, len)) { close(fd); return false; }
        size_t got = 0u;
        while (got < len) {
            ssize_t r = pread(fd, out->data + got, len - got, (off_t)(offset + got));
            if (r <= 0) { close(fd); cddb_buf_destroy(out); return false; }
            got += (size_t)r;
        }
        out->len = len;
    }
    close(fd);
    return true;
}

static bool write_all_fd(int fd, const uint8_t *p, size_t len) {
    size_t sent = 0u;
    while (sent < len) {
        ssize_t w = write(fd, p + sent, len - sent);
        if (w <= 0) return false;
        sent += (size_t)w;
    }
    return true;
}

static bool std_write_all(cddb_fs_t *fs, const char *path, const void *data, size_t len) {
    (void)fs;
    int fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) return false;
    bool ok = write_all_fd(fd, (const uint8_t *)data, len) && (fsync(fd) == 0);
    close(fd);
    return ok;
}

static bool std_append_all(cddb_fs_t *fs, const char *path, const void *data, size_t len, uint64_t *out_off) {
    (void)fs;
    int fd = open(path, O_WRONLY | O_CREAT | O_APPEND, 0644);
    if (fd < 0) return false;
    struct stat st;
    if (fstat(fd, &st) != 0) { close(fd); return false; }
    if (out_off) *out_off = (uint64_t)st.st_size;
    bool ok = write_all_fd(fd, (const uint8_t *)data, len);
    close(fd);
    return ok;
}

static bool std_truncate(cddb_fs_t *fs, const char *path, uint64_t new_len) {
    (void)fs;
    return truncate(path, (off_t)new_len) == 0;
}

static bool std_rename(cddb_fs_t *fs, const char *from, const char *to) {
    (void)fs;
    return rename(from, to) == 0;
}

static bool std_exists(cddb_fs_t *fs, const char *path) {
    (void)fs;
    return access(path, F_OK) == 0;
}

static void std_destroy(cddb_fs_t *fs) { free(fs); }

cddb_fs_t *cddb_std_fs_new(void) {
    cddb_fs_t *fs = (cddb_fs_t *)calloc(1u, sizeof(cddb_fs_t));
    if (!fs) return NULL;
    fs->is_std = true;
    fs->create_dir_all = std_mkdir;
    fs->read_all = std_read_all;
    fs->read_range = std_read_range;
    fs->write_all = std_write_all;
    fs->append_all = std_append_all;
    fs->truncate_file = std_truncate;
    fs->rename_file = std_rename;
    fs->exists = std_exists;
    fs->destroy = std_destroy;
    return fs;
}

/* =========================================================================
 * WAL Providers (Noop, MemoryWal, StdWal)
 * ========================================================================= */
typedef enum { WAL_NOOP = 0, WAL_MEM = 1, WAL_STD = 2 } wal_impl_kind_t;

struct cddb_wal {
    wal_impl_kind_t kind;
    char *path;
    cddb_fs_t *fs;
    bool strict_sync;
    bool async_mode;
    uint32_t interval_ms;
    pthread_mutex_t mu;
    pthread_cond_t cv;
    pthread_cond_t flush_cv;
    FILE *fp;
    cddb_buf_t staged;
    bool stop;
    bool flush_req;
    uint64_t flush_seq;
    uint64_t flushed_seq;
    pthread_t flusher;
    bool flusher_started;
};

static bool encode_cmds_buf(const cddb_write_cmd_t *cmds, size_t count, cddb_buf_t *out) {
    cddb_buf_init(out);
    cddb_buf_t scratch;
    cddb_buf_init(&scratch);
    for (size_t i = 0; i < count; i++) {
        scratch.len = 0u;
        if (!cddb_write_cmd_encode(&cmds[i], &scratch) ||
            !cddb_encode_frame(scratch.data, scratch.len, out)) {
            cddb_buf_destroy(&scratch);
            cddb_buf_destroy(out);
            return false;
        }
    }
    cddb_buf_destroy(&scratch);
    return true;
}

static bool replay_wal_from_fs(cddb_fs_t *fs, const char *path, cddb_write_cmd_t **out_cmds, size_t *out_count) {
    *out_cmds = NULL;
    *out_count = 0u;
    if (!fs->exists(fs, path)) return true;
    cddb_buf_t raw;
    if (!fs->read_all(fs, path, &raw)) return false;
    cddb_slice_t *frames = NULL;
    size_t valid_end = 0u;
    size_t nf = cddb_decode_frames(raw.data, raw.len, &frames, &valid_end);
    if (nf > 0u) {
        cddb_write_cmd_t *arr = (cddb_write_cmd_t *)calloc(nf, sizeof(cddb_write_cmd_t));
        if (!arr) { free(frames); cddb_buf_destroy(&raw); return false; }
        size_t cnt = 0u;
        for (size_t i = 0; i < nf; i++) {
            if (cddb_write_cmd_decode(frames[i].ptr, frames[i].len, &arr[cnt])) cnt++;
        }
        *out_cmds = arr;
        *out_count = cnt;
    }
    free(frames);
    if (valid_end < raw.len) (void)fs->truncate_file(fs, path, (uint64_t)valid_end);
    cddb_buf_destroy(&raw);
    return true;
}

static void *wal_flusher_main(void *arg) {
    cddb_wal_t *w = (cddb_wal_t *)arg;
    cddb_buf_t local;
    cddb_buf_init(&local);
    for (;;) {
        pthread_mutex_lock(&w->mu);
        while (!w->stop && w->staged.len == 0u && !w->flush_req) {
            pthread_cond_wait(&w->cv, &w->mu);
        }
        if (!w->stop && w->staged.len < 64u * 1024u && !w->flush_req && w->interval_ms > 0u) {
            struct timespec ts;
            clock_gettime(CLOCK_REALTIME, &ts);
            uint64_t nsec = (uint64_t)ts.tv_nsec + (uint64_t)w->interval_ms * 1000000ULL;
            ts.tv_sec += (time_t)(nsec / 1000000000ULL);
            ts.tv_nsec = (long)(nsec % 1000000000ULL);
            (void)pthread_cond_timedwait(&w->cv, &w->mu, &ts);
        }
        bool stopping = w->stop;
        uint64_t target_seq = w->flush_seq;
        if (w->staged.len > 0u) {
            cddb_buf_t tmp = local;
            local = w->staged;
            w->staged = tmp;
            w->staged.len = 0u;
        }
        w->flush_req = false;
        if (local.len > 0u && w->fp) {
            (void)fwrite(local.data, 1u, local.len, w->fp);
            (void)fflush(w->fp);
            (void)fsync(fileno(w->fp));
            local.len = 0u;
        } else if (w->fp) {
            (void)fflush(w->fp);
            (void)fsync(fileno(w->fp));
        }
        w->flushed_seq = target_seq;
        pthread_cond_broadcast(&w->flush_cv);
        pthread_mutex_unlock(&w->mu);
        if (stopping) break;
    }
    cddb_buf_destroy(&local);
    return NULL;
}

cddb_wal_t *cddb_wal_noop_new(void) {
    cddb_wal_t *w = (cddb_wal_t *)calloc(1u, sizeof(cddb_wal_t));
    if (w) w->kind = WAL_NOOP;
    return w;
}

cddb_wal_t *cddb_wal_memory_new(const char *path, cddb_fs_t *fs) {
    cddb_wal_t *w = (cddb_wal_t *)calloc(1u, sizeof(cddb_wal_t));
    if (!w) return NULL;
    w->kind = WAL_MEM;
    w->path = io_strdup(path);
    w->fs = fs;
    if (!w->path) { free(w); return NULL; }
    return w;
}

cddb_wal_t *cddb_wal_std_new(const char *path, cddb_fs_t *fs, cddb_wal_mode_t mode, uint32_t interval_ms) {
    if (mode == CDDB_WAL_NOOP) return cddb_wal_noop_new();
    cddb_wal_t *w = (cddb_wal_t *)calloc(1u, sizeof(cddb_wal_t));
    if (!w) return NULL;
    w->kind = WAL_STD;
    w->path = io_strdup(path);
    w->fs = fs;
    w->strict_sync = (mode == CDDB_WAL_SYNC);
    w->async_mode = (mode == CDDB_WAL_ASYNC_GROUP_COMMIT);
    w->interval_ms = interval_ms;
    w->fp = fopen(path, "ab");
    if (!w->path || !w->fp) {
        if (w->fp) fclose(w->fp);
        free(w->path);
        free(w);
        return NULL;
    }
    pthread_mutex_init(&w->mu, NULL);
    pthread_cond_init(&w->cv, NULL);
    pthread_cond_init(&w->flush_cv, NULL);
    cddb_buf_init(&w->staged);
    if (w->async_mode) {
        if (pthread_create(&w->flusher, NULL, wal_flusher_main, w) == 0) w->flusher_started = true;
    }
    return w;
}

cddb_wal_t *cddb_wal_std_buffered_new(const char *path, cddb_fs_t *fs) {
    cddb_wal_t *w = cddb_wal_std_new(path, fs, CDDB_WAL_SYNC, 0u);
    if (w) w->strict_sync = false;
    return w;
}

void cddb_wal_destroy(cddb_wal_t *w) {
    if (!w) return;
    if (w->kind == WAL_STD) {
        if (w->flusher_started) {
            pthread_mutex_lock(&w->mu);
            w->stop = true;
            pthread_cond_broadcast(&w->cv);
            pthread_mutex_unlock(&w->mu);
            pthread_join(w->flusher, NULL);
        }
        if (w->fp) fclose(w->fp);
        cddb_buf_destroy(&w->staged);
        pthread_cond_destroy(&w->flush_cv);
        pthread_cond_destroy(&w->cv);
        pthread_mutex_destroy(&w->mu);
    }
    free(w->path);
    free(w);
}

bool cddb_wal_append(cddb_wal_t *w, const cddb_write_cmd_t *cmds, size_t count) {
    if (!w) return false;
    if (w->kind == WAL_NOOP || count == 0u) return true;
    cddb_buf_t buf;
    if (!encode_cmds_buf(cmds, count, &buf)) return false;
    bool ok = true;
    if (w->kind == WAL_MEM) {
        ok = w->fs->append_all(w->fs, w->path, buf.data, buf.len, NULL);
    } else {
        pthread_mutex_lock(&w->mu);
        if (w->async_mode) {
            ok = cddb_buf_push_bytes(&w->staged, buf.data, buf.len);
            pthread_cond_signal(&w->cv);
        } else if (w->fp) {
            ok = (buf.len == 0u || fwrite(buf.data, 1u, buf.len, w->fp) == buf.len);
            if (ok && w->strict_sync) ok = (fflush(w->fp) == 0 && fsync(fileno(w->fp)) == 0);
        } else {
            ok = false;
        }
        pthread_mutex_unlock(&w->mu);
    }
    cddb_buf_destroy(&buf);
    return ok;
}

bool cddb_wal_sync(cddb_wal_t *w) {
    if (!w) return false;
    if (w->kind != WAL_STD) return true;
    pthread_mutex_lock(&w->mu);
    bool ok = true;
    if (w->async_mode) {
        uint64_t seq = ++w->flush_seq;
        w->flush_req = true;
        pthread_cond_signal(&w->cv);
        while (w->flushed_seq < seq) pthread_cond_wait(&w->flush_cv, &w->mu);
    } else if (w->fp) {
        ok = (fflush(w->fp) == 0 && fsync(fileno(w->fp)) == 0);
    }
    pthread_mutex_unlock(&w->mu);
    return ok;
}

bool cddb_wal_replay(cddb_wal_t *w, cddb_write_cmd_t **out_cmds, size_t *out_count) {
    if (!w) return false;
    if (w->kind == WAL_NOOP) { *out_cmds = NULL; *out_count = 0u; return true; }
    if (!cddb_wal_sync(w)) return false;
    return replay_wal_from_fs(w->fs, w->path, out_cmds, out_count);
}

bool cddb_wal_truncate(cddb_wal_t *w) {
    if (!w) return false;
    if (w->kind == WAL_NOOP) return true;
    if (w->kind == WAL_MEM) return w->fs->write_all(w->fs, w->path, "", 0u);
    if (!cddb_wal_sync(w)) return false;
    pthread_mutex_lock(&w->mu);
    if (w->fp) fclose(w->fp);
    FILE *tf = fopen(w->path, "wb");
    if (tf) fclose(tf);
    w->fp = fopen(w->path, "ab");
    bool ok = (w->fp != NULL);
    pthread_mutex_unlock(&w->mu);
    return ok;
}

/* =========================================================================
 * Append-Only CRC32 Storage (entities.bin)
 * ========================================================================= */
#define REC_ENTITY 0u
#define REC_TOMBSTONE 1u

static void disk_idx_drop_cb(void *ptr) {
    cddb_sharded_idx_t *idx = (cddb_sharded_idx_t *)ptr;
    if (idx) { cddb_sharded_idx_destroy(idx); free(idx); }
}

static bool encode_entity_rec(const cddb_entity_t *e, cddb_buf_t *scratch, cddb_buf_t *out) {
    scratch->len = 0u;
    return cddb_buf_push_u8(scratch, REC_ENTITY) &&
           cddb_entity_encode(e, scratch) &&
           cddb_encode_frame(scratch->data, scratch->len, out);
}

static bool encode_tomb_rec(uint64_t eid, cddb_buf_t *out) {
    uint8_t pl[9];
    pl[0] = REC_TOMBSTONE;
    for (int i = 0; i < 8; i++) pl[1 + i] = (uint8_t)((eid >> (i * 8)) & 0xFFu);
    return cddb_encode_frame(pl, sizeof(pl), out);
}

static bool decode_entity_frame(const uint8_t *f, size_t flen, cddb_entity_t *out) {
    if (!f || flen < CDDB_FRAME_HEADER_LEN || memcmp(f, "CDDB", 4u) != 0) return false;
    size_t p = 4u;
    uint32_t plen = 0u, ecrc = 0u;
    if (!cddb_read_u32(f, flen, &p, &plen) || !cddb_read_u32(f, flen, &p, &ecrc)) return false;
    if ((size_t)plen + CDDB_FRAME_HEADER_LEN != flen) return false;
    const uint8_t *pl = f + CDDB_FRAME_HEADER_LEN;
    if (plen == 0u || pl[0] != REC_ENTITY || cddb_crc32_ieee(pl, plen) != ecrc) return false;
    size_t ep = 1u;
    if (!cddb_entity_decode_from(pl, plen, &ep, out)) return false;
    if (ep != plen) { cddb_entity_destroy(out); return false; }
    return true;
}

bool cddb_storage_open(cddb_storage_t *st, const char *dir_path, cddb_fs_t *fs) {
    if (!st || !dir_path || !fs) return false;
    memset(st, 0, sizeof(*st));
    st->write_fd = -1;
    st->read_fd = -1;
    if (!fs->create_dir_all(fs, dir_path)) return false;
    st->dir_path = io_strdup(dir_path);
    st->data_path = io_join_path(dir_path, "entities.bin");
    st->fs = fs;
    if (!st->dir_path || !st->data_path || !dc_qsbr_collector_init(&st->collector, CDDB_MAX_THREADS)) {
        cddb_storage_destroy(st);
        return false;
    }
    dc_spin_mutex_init(&st->write_lock);

    cddb_sharded_idx_t *init_idx = (cddb_sharded_idx_t *)calloc(1u, sizeof(cddb_sharded_idx_t));
    cddb_sharded_idx_t *wr_idx = (cddb_sharded_idx_t *)calloc(1u, sizeof(cddb_sharded_idx_t));
    if (!init_idx || !wr_idx) { free(init_idx); free(wr_idx); cddb_storage_destroy(st); return false; }
    cddb_sharded_idx_init(init_idx);

    uint64_t valid_len = 0ULL;
    if (fs->exists(fs, st->data_path)) {
        cddb_buf_t raw;
        if (!fs->read_all(fs, st->data_path, &raw)) {
            free(init_idx); free(wr_idx); cddb_storage_destroy(st); return false;
        }
        size_t pos = 0u;
        while (pos <= raw.len && raw.len - pos >= CDDB_FRAME_HEADER_LEN) {
            if (memcmp(raw.data + pos, "CDDB", 4u) != 0) break;
            size_t p = pos + 4u;
            uint32_t plen = 0u, ecrc = 0u;
            if (!cddb_read_u32(raw.data, raw.len, &p, &plen) || !cddb_read_u32(raw.data, raw.len, &p, &ecrc)) break;
            if ((size_t)plen > raw.len - p) break;
            const uint8_t *pl = raw.data + p;
            if (cddb_crc32_ieee(pl, plen) != ecrc) break;
            size_t flen = CDDB_FRAME_HEADER_LEN + (size_t)plen;
            if (plen > 0u && pl[0] == REC_ENTITY) {
                cddb_entity_t e;
                size_t ep = 1u;
                if (cddb_entity_decode_from(pl, plen, &ep, &e)) {
                    if (ep == plen) (void)cddb_sharded_idx_insert(init_idx, e.entity_id, (uint64_t)pos, (uint64_t)flen, NULL);
                    cddb_entity_destroy(&e);
                }
            } else if (plen == 9u && pl[0] == REC_TOMBSTONE) {
                size_t ep = 1u;
                uint64_t eid = 0ULL;
                if (cddb_read_u64(pl, plen, &ep, &eid)) (void)cddb_sharded_idx_remove(init_idx, eid, NULL, NULL);
            }
            pos = p + (size_t)plen;
        }
        if (pos < raw.len) (void)fs->truncate_file(fs, st->data_path, (uint64_t)pos);
        valid_len = (uint64_t)pos;
        cddb_buf_destroy(&raw);
    }

    if (fs->is_std) {
        st->write_fd = open(st->data_path, O_WRONLY | O_CREAT | O_APPEND, 0644);
        st->read_fd = open(st->data_path, O_RDONLY);
        if (st->write_fd < 0 || st->read_fd < 0) {
            cddb_sharded_idx_destroy(init_idx); free(init_idx); free(wr_idx);
            cddb_storage_destroy(st); return false;
        }
    }
    (void)cddb_sharded_idx_clone(wr_idx, init_idx);
    dc_rcu_cell_init(&st->disk_index, init_idx);
    st->write_index = wr_idx;
    st->next_offset = valid_len;
    return true;
}

void cddb_storage_destroy(cddb_storage_t *st) {
    if (!st) return;
    dc_rcu_cell_destroy(&st->disk_index, disk_idx_drop_cb);
    if (st->write_index) { cddb_sharded_idx_destroy(st->write_index); free(st->write_index); st->write_index = NULL; }
    dc_qsbr_collector_destroy(&st->collector);
    if (st->write_fd >= 0) close(st->write_fd);
    if (st->read_fd >= 0) close(st->read_fd);
    free(st->dir_path);
    free(st->data_path);
    memset(st, 0, sizeof(*st));
    st->write_fd = -1;
    st->read_fd = -1;
}

bool cddb_storage_append_batch(cddb_storage_t *st, const cddb_write_cmd_t *cmds, size_t count) {
    if (!st) return false;
    if (count == 0u) return true;
    typedef struct { bool is_del; uint64_t eid, rel_off; size_t flen; } plan_t;
    size_t cap_plans = 0u;
    for (size_t i = 0; i < count; i++) {
        cap_plans += (cmds[i].kind == CDDB_CMD_BATCH_INSERT) ? cmds[i].batch_len : 1u;
    }
    if (cap_plans == 0u) return true;
    plan_t *plans = (plan_t *)malloc(cap_plans * sizeof(plan_t));
    if (!plans) return false;

    cddb_buf_t buf, scratch;
    cddb_buf_init(&buf);
    cddb_buf_init(&scratch);
    size_t np = 0u;
    bool ok = true;
    for (size_t i = 0; i < count && ok; i++) {
        const cddb_write_cmd_t *c = &cmds[i];
        if (c->kind == CDDB_CMD_INSERT) {
            uint64_t ro = (uint64_t)buf.len;
            ok = encode_entity_rec(&c->entity, &scratch, &buf);
            plans[np++] = (plan_t){ false, c->entity.entity_id, ro, buf.len - (size_t)ro };
        } else if (c->kind == CDDB_CMD_BATCH_INSERT) {
            for (size_t j = 0; j < c->batch_len && ok; j++) {
                uint64_t ro = (uint64_t)buf.len;
                ok = encode_entity_rec(&c->batch[j], &scratch, &buf);
                plans[np++] = (plan_t){ false, c->batch[j].entity_id, ro, buf.len - (size_t)ro };
            }
        } else if (c->kind == CDDB_CMD_DELETE) {
            ok = encode_tomb_rec(c->entity_id, &buf);
            plans[np++] = (plan_t){ true, c->entity_id, 0ULL, 0u };
        }
    }
    cddb_buf_destroy(&scratch);
    if (!ok) { free(plans); cddb_buf_destroy(&buf); return false; }

    dc_spin_mutex_lock(&st->write_lock);
    uint64_t base_off = st->next_offset;
    if (st->fs->is_std) {
        ok = (buf.len == 0u || write_all_fd(st->write_fd, buf.data, buf.len));
    } else {
        ok = st->fs->append_all(st->fs, st->data_path, buf.data, buf.len, &base_off);
    }
    if (ok) {
        st->next_offset = base_off + (uint64_t)buf.len;
        for (size_t i = 0; i < np && ok; i++) {
            if (plans[i].is_del) (void)cddb_sharded_idx_remove(st->write_index, plans[i].eid, NULL, NULL);
            else ok = cddb_sharded_idx_insert(st->write_index, plans[i].eid, base_off + plans[i].rel_off, (uint64_t)plans[i].flen, NULL);
        }
        if (ok) {
            cddb_sharded_idx_t *pub = (cddb_sharded_idx_t *)calloc(1u, sizeof(cddb_sharded_idx_t));
            if (pub && cddb_sharded_idx_clone(pub, st->write_index)) {
                (void)dc_rcu_cell_swap(&st->disk_index, pub, &st->collector, disk_idx_drop_cb);
            } else { free(pub); ok = false; }
        }
    }
    dc_spin_mutex_unlock(&st->write_lock);
    (void)dc_qsbr_collector_collect(&st->collector);
    free(plans);
    cddb_buf_destroy(&buf);
    return ok;
}

static bool read_entry_at(cddb_storage_t *st, uint64_t off, size_t flen, cddb_entity_t *out) {
    cddb_buf_t f;
    cddb_buf_init(&f);
    if (st->fs->is_std && st->read_fd >= 0) {
        if (!cddb_buf_reserve(&f, flen)) return false;
        size_t got = 0u;
        while (got < flen) {
            ssize_t r = pread(st->read_fd, f.data + got, flen - got, (off_t)(off + got));
            if (r <= 0) { cddb_buf_destroy(&f); return false; }
            got += (size_t)r;
        }
        f.len = flen;
    } else {
        if (!st->fs->read_range(st->fs, st->data_path, off, flen, &f)) return false;
    }
    bool ok = decode_entity_frame(f.data, f.len, out);
    cddb_buf_destroy(&f);
    return ok;
}

bool cddb_storage_read_entity(cddb_storage_t *st, uint64_t entity_id, cddb_entity_t *out) {
    if (!st || !out) return false;
    dc_qsbr_participant_t part;
    if (!dc_qsbr_register(&st->collector.domain, &part)) return false;
    dc_qsbr_guard_t g = dc_qsbr_pin(&part);
    const cddb_sharded_idx_t *idx = (const cddb_sharded_idx_t *)dc_rcu_cell_load(&st->disk_index, &g);
    uint64_t off = 0ULL, flen = 0ULL;
    bool found = idx && cddb_sharded_idx_get(idx, entity_id, &off, &flen);
    bool ok = found && read_entry_at(st, off, (size_t)flen, out);
    dc_qsbr_unpin(&g);
    dc_qsbr_unregister(&part);
    return ok;
}

bool cddb_storage_load_all_live(cddb_storage_t *st, cddb_entity_t **out_entities, size_t *out_count) {
    *out_entities = NULL;
    *out_count = 0u;
    if (!st) return false;
    dc_qsbr_participant_t part;
    if (!dc_qsbr_register(&st->collector.domain, &part)) return false;
    dc_qsbr_guard_t g = dc_qsbr_pin(&part);
    const cddb_sharded_idx_t *idx = (const cddb_sharded_idx_t *)dc_rcu_cell_load(&st->disk_index, &g);
    if (!idx || idx->len == 0u) {
        dc_qsbr_unpin(&g); dc_qsbr_unregister(&part);
        return true;
    }
    cddb_entity_t *arr = (cddb_entity_t *)calloc(idx->len, sizeof(cddb_entity_t));
    if (!arr) { dc_qsbr_unpin(&g); dc_qsbr_unregister(&part); return false; }
    size_t n = 0u;
    for (size_t s = 0; s < CDDB_DIR_SHARDS; s++) {
        const cddb_idx_shard_t *sh = idx->shards[s];
        if (!sh) continue;
        for (size_t i = 0; i < sh->cap; i++) {
            if (sh->states[i] == 1u && n < idx->len) {
                if (read_entry_at(st, sh->entries[i].val_a, (size_t)sh->entries[i].val_b, &arr[n])) n++;
            }
        }
    }
    dc_qsbr_unpin(&g);
    dc_qsbr_unregister(&part);
    *out_entities = arr;
    *out_count = n;
    return true;
}

bool cddb_storage_compact(cddb_storage_t *st, size_t *out_live) {
    if (!st) return false;
    dc_spin_mutex_lock(&st->write_lock);
    cddb_buf_t comp, scratch;
    cddb_buf_init(&comp);
    cddb_buf_init(&scratch);
    cddb_sharded_idx_t *next_idx = (cddb_sharded_idx_t *)calloc(1u, sizeof(cddb_sharded_idx_t));
    if (!next_idx) { dc_spin_mutex_unlock(&st->write_lock); return false; }
    cddb_sharded_idx_init(next_idx);

    bool ok = true;
    for (size_t s = 0; s < CDDB_DIR_SHARDS && ok; s++) {
        const cddb_idx_shard_t *sh = st->write_index->shards[s];
        if (!sh) continue;
        for (size_t i = 0; i < sh->cap && ok; i++) {
            if (sh->states[i] != 1u) continue;
            cddb_entity_t e;
            if (read_entry_at(st, sh->entries[i].val_a, (size_t)sh->entries[i].val_b, &e)) {
                uint64_t off = (uint64_t)comp.len;
                ok = encode_entity_rec(&e, &scratch, &comp) &&
                     cddb_sharded_idx_insert(next_idx, e.entity_id, off, (uint64_t)(comp.len - (size_t)off), NULL);
                cddb_entity_destroy(&e);
            }
        }
    }
    cddb_buf_destroy(&scratch);

    char *tmp = io_join_path(st->dir_path, "entities.bin.tmp");
    if (!tmp) ok = false;
    if (ok) ok = st->fs->write_all(st->fs, tmp, comp.data, comp.len) && st->fs->rename_file(st->fs, tmp, st->data_path);
    free(tmp);
    if (ok && st->fs->is_std) {
        if (st->write_fd >= 0) close(st->write_fd);
        if (st->read_fd >= 0) close(st->read_fd);
        st->write_fd = open(st->data_path, O_WRONLY | O_CREAT | O_APPEND, 0644);
        st->read_fd = open(st->data_path, O_RDONLY);
        ok = (st->write_fd >= 0 && st->read_fd >= 0);
    }
    if (ok) {
        size_t cnt = next_idx->len;
        cddb_sharded_idx_destroy(st->write_index);
        free(st->write_index);
        st->write_index = (cddb_sharded_idx_t *)calloc(1u, sizeof(cddb_sharded_idx_t));
        if (st->write_index && cddb_sharded_idx_clone(st->write_index, next_idx)) {
            st->next_offset = (uint64_t)comp.len;
            (void)dc_rcu_cell_swap(&st->disk_index, next_idx, &st->collector, disk_idx_drop_cb);
            if (out_live) *out_live = cnt;
        } else {
            cddb_sharded_idx_destroy(next_idx); free(next_idx); ok = false;
        }
    } else {
        cddb_sharded_idx_destroy(next_idx); free(next_idx);
    }
    cddb_buf_destroy(&comp);
    dc_spin_mutex_unlock(&st->write_lock);
    (void)dc_qsbr_collector_collect(&st->collector);
    return ok;
}

bool cddb_storage_sync(cddb_storage_t *st) {
    if (!st) return false;
    if (!st->fs->is_std) return true;
    dc_spin_mutex_lock(&st->write_lock);
    bool ok = (st->write_fd < 0) || (fsync(st->write_fd) == 0);
    dc_spin_mutex_unlock(&st->write_lock);
    return ok;
}

size_t cddb_storage_live_count(cddb_storage_t *st) {
    if (!st) return 0u;
    dc_spin_mutex_lock(&st->write_lock);
    size_t n = st->write_index ? st->write_index->len : 0u;
    dc_spin_mutex_unlock(&st->write_lock);
    return n;
}

bool cddb_recover_into_table(cddb_storage_t *st, cddb_wal_t *wal, cddb_table_t *table) {
    if (!st || !wal || !table) return false;
    cddb_entity_t *persisted = NULL;
    size_t np = 0u;
    if (!cddb_storage_load_all_live(st, &persisted, &np)) return false;
    bool ok = true;
    if (np > 0u) {
        cddb_write_cmd_t batch = cddb_cmd_batch_insert(persisted, np);
        ok = cddb_table_apply_batch(table, &batch, 1u);
        cddb_write_cmd_destroy(&batch);
    }
    for (size_t i = 0; i < np; i++) cddb_entity_destroy(&persisted[i]);
    free(persisted);
    if (!ok) return false;

    cddb_write_cmd_t *wcmds = NULL;
    size_t nw = 0u;
    if (!cddb_wal_replay(wal, &wcmds, &nw)) return false;
    if (nw > 0u) {
        ok = cddb_storage_append_batch(st, wcmds, nw) &&
             cddb_storage_sync(st) &&
             cddb_wal_truncate(wal) &&
             cddb_table_apply_batch(table, wcmds, nw);
        for (size_t i = 0; i < nw; i++) cddb_write_cmd_destroy(&wcmds[i]);
        free(wcmds);
    }
    return ok;
}

/* =========================================================================
 * CDCS Columnar Snapshot Writer & Reader
 * ========================================================================= */
void cddb_snapshot_writer_init(cddb_snapshot_writer_t *w) {
    if (!w) return;
    memset(w, 0, sizeof(*w));
    cddb_buf_init(&w->image);
    if (cddb_buf_reserve(&w->image, CDDB_CDCS_HEADER_LEN)) {
        memset(w->image.data, 0, CDDB_CDCS_HEADER_LEN);
        w->image.len = CDDB_CDCS_HEADER_LEN;
    }
}

void cddb_snapshot_writer_destroy(cddb_snapshot_writer_t *w) {
    if (!w) return;
    cddb_buf_destroy(&w->image);
    for (size_t i = 0; i < w->len; i++) free(w->entries[i].name);
    free(w->entries);
    memset(w, 0, sizeof(*w));
}

static bool snap_add_entry(
    cddb_snapshot_writer_t *w, const char *name, cddb_cdcs_kind_t kind, uint64_t offset) {
    size_t blen = w->image.len - (size_t)offset;
    if (blen > UINT32_MAX) return false;
    uint32_t crc = cddb_crc32_ieee(w->image.data + (size_t)offset, blen);
    if (w->len == w->cap) {
        size_t ncap = w->cap ? w->cap * 2u : 8u;
        cddb_cdcs_meta_t *ne = (cddb_cdcs_meta_t *)realloc(w->entries, ncap * sizeof(cddb_cdcs_meta_t));
        if (!ne) return false;
        w->entries = ne;
        w->cap = ncap;
    }
    char *dup = io_strdup(name);
    if (!dup) return false;
    w->entries[w->len++] = (cddb_cdcs_meta_t){ dup, kind, offset, (uint32_t)blen, crc };
    return true;
}

bool cddb_snapshot_writer_add_u32(cddb_snapshot_writer_t *w, const char *name, const cddb_col_t *col) {
    if (!w || !name || !col) return false;
    uint64_t off = (uint64_t)w->image.len;
    return cddb_col_encode(col, &w->image) && snap_add_entry(w, name, CDDB_CDCS_INT_U32, off);
}

bool cddb_snapshot_writer_add_str(cddb_snapshot_writer_t *w, const char *name, const cddb_col_t *col) {
    if (!w || !name || !col) return false;
    uint64_t off = (uint64_t)w->image.len;
    return cddb_col_encode(col, &w->image) && snap_add_entry(w, name, CDDB_CDCS_STR, off);
}

bool cddb_snapshot_writer_add_blob(cddb_snapshot_writer_t *w, const char *name, const cddb_col_t *col) {
    if (!w || !name || !col) return false;
    uint64_t off = (uint64_t)w->image.len;
    return cddb_col_encode(col, &w->image) && snap_add_entry(w, name, CDDB_CDCS_BLOB, off);
}

bool cddb_snapshot_writer_add_dict(cddb_snapshot_writer_t *w, const char *name, const cddb_dict_col_t *dc) {
    if (!w || !name || !dc) return false;
    uint64_t off = (uint64_t)w->image.len;
    return cddb_dict_col_encode(dc, &w->image) && snap_add_entry(w, name, CDDB_CDCS_DICT, off);
}

static bool encode_row_dir(const cddb_table_snap_t *snap, cddb_buf_t *out) {
    if (!cddb_buf_push_u64(out, (uint64_t)snap->entity_to_row.len)) return false;
    for (size_t s = 0; s < CDDB_DIR_SHARDS; s++) {
        const cddb_idx_shard_t *sh = snap->entity_to_row.shards[s];
        if (!sh) continue;
        for (size_t i = 0; i < sh->cap; i++) {
            if (sh->states[i] == 1u) {
                if (!cddb_buf_push_u64(out, sh->entries[i].key) ||
                    !cddb_buf_push_u64(out, sh->entries[i].val_a)) return false;
            }
        }
    }
    if (!cddb_buf_push_u64(out, (uint64_t)snap->row_to_entity->len)) return false;
    for (size_t r = 0; r < snap->row_to_entity->len; r++) {
        if (!cddb_buf_push_u64(out, snap->row_to_entity->items[r])) return false;
    }
    if (!cddb_buf_push_u64(out, (uint64_t)snap->free_rows->len)) return false;
    for (size_t i = 0; i < snap->free_rows->len; i++) {
        if (!cddb_buf_push_u64(out, (uint64_t)snap->free_rows->items[i])) return false;
    }
    return true;
}

bool cddb_snapshot_writer_add_table(cddb_snapshot_writer_t *w, cddb_table_t *table) {
    if (!w || !table) return false;
    dc_qsbr_participant_t part;
    if (!dc_qsbr_register(&table->collector.domain, &part)) return false;
    dc_qsbr_guard_t g = dc_qsbr_pin(&part);
    const cddb_table_snap_t *snap = cddb_table_load_snap(table, &g);
    bool ok = snap != NULL;
    if (ok) {
        uint64_t roff = (uint64_t)w->image.len;
        ok = encode_row_dir(snap, &w->image) && snap_add_entry(w, "__row_dir__", CDDB_CDCS_ROW_DIR, roff);
        for (size_t i = 0; i < snap->num_cols[0] && ok; i++) {
            const cddb_col_t *c = (const cddb_col_t *)dc_rcu_cell_load(&snap->cols[0][i]->rcu, &g);
            ok = cddb_snapshot_writer_add_u32(w, snap->cols[0][i]->name, c);
        }
        for (size_t i = 0; i < snap->num_cols[1] && ok; i++) {
            const cddb_col_t *c = (const cddb_col_t *)dc_rcu_cell_load(&snap->cols[1][i]->rcu, &g);
            ok = cddb_snapshot_writer_add_str(w, snap->cols[1][i]->name, c);
        }
        for (size_t i = 0; i < snap->num_cols[2] && ok; i++) {
            const cddb_col_t *c = (const cddb_col_t *)dc_rcu_cell_load(&snap->cols[2][i]->rcu, &g);
            ok = cddb_snapshot_writer_add_blob(w, snap->cols[2][i]->name, c);
        }
    }
    dc_qsbr_unpin(&g);
    dc_qsbr_unregister(&part);
    return ok;
}

bool cddb_snapshot_writer_write_to(const cddb_snapshot_writer_t *w, cddb_fs_t *fs, const char *path) {
    if (!w || !fs || !path) return false;
    const char *slash = strrchr(path, '/');
    if (slash && slash > path) {
        size_t plen = (size_t)(slash - path);
        char *parent = (char *)malloc(plen + 1u);
        if (parent) {
            memcpy(parent, path, plen);
            parent[plen] = '\0';
            (void)fs->create_dir_all(fs, parent);
            free(parent);
        }
    }
    cddb_buf_t dir_pl;
    cddb_buf_init(&dir_pl);
    if (!cddb_buf_push_u32(&dir_pl, (uint32_t)w->len)) { cddb_buf_destroy(&dir_pl); return false; }
    for (size_t i = 0; i < w->len; i++) {
        const cddb_cdcs_meta_t *m = &w->entries[i];
        if (!cddb_buf_push_len_bytes(&dir_pl, m->name, strlen(m->name)) ||
            !cddb_buf_push_u8(&dir_pl, (uint8_t)m->kind) ||
            !cddb_buf_push_u64(&dir_pl, m->offset) ||
            !cddb_buf_push_u32(&dir_pl, m->byte_len) ||
            !cddb_buf_push_u32(&dir_pl, m->crc32)) {
            cddb_buf_destroy(&dir_pl);
            return false;
        }
    }
    uint64_t dir_off = (uint64_t)w->image.len;
    uint32_t dir_crc = cddb_crc32_ieee(dir_pl.data, dir_pl.len);
    uint32_t dir_len = (uint32_t)(4u + dir_pl.len);

    cddb_buf_t out;
    cddb_buf_init(&out);
    if (!cddb_buf_push_bytes(&out, w->image.data, w->image.len) ||
        !cddb_buf_push_u32(&out, dir_crc) ||
        !cddb_buf_push_bytes(&out, dir_pl.data, dir_pl.len)) {
        cddb_buf_destroy(&dir_pl);
        cddb_buf_destroy(&out);
        return false;
    }
    cddb_buf_destroy(&dir_pl);
    memcpy(out.data, "CDCS", 4u);
    uint32_t ver = CDDB_CDCS_VERSION;
    for (int i = 0; i < 4; i++) out.data[4 + i] = (uint8_t)((ver >> (i * 8)) & 0xFFu);
    for (int i = 0; i < 8; i++) out.data[8 + i] = (uint8_t)((dir_off >> (i * 8)) & 0xFFu);
    for (int i = 0; i < 4; i++) out.data[16 + i] = (uint8_t)((dir_len >> (i * 8)) & 0xFFu);

    size_t pl = strlen(path);
    char *tmp = (char *)malloc(pl + 5u);
    if (!tmp) { cddb_buf_destroy(&out); return false; }
    memcpy(tmp, path, pl);
    memcpy(tmp + pl, ".tmp", 5u);
    bool ok = fs->write_all(fs, tmp, out.data, out.len) && fs->rename_file(fs, tmp, path);
    free(tmp);
    cddb_buf_destroy(&out);
    return ok;
}

static bool parse_cdcs_header(const uint8_t *hdr, size_t hlen, uint64_t *out_off, uint32_t *out_len) {
    if (!hdr || hlen < CDDB_CDCS_HEADER_LEN || memcmp(hdr, "CDCS", 4u) != 0) return false;
    size_t p = 4u;
    uint32_t ver = 0u, dlen = 0u;
    uint64_t doff = 0ULL;
    if (!cddb_read_u32(hdr, hlen, &p, &ver) ||
        !cddb_read_u64(hdr, hlen, &p, &doff) ||
        !cddb_read_u32(hdr, hlen, &p, &dlen)) return false;
    if (ver != CDDB_CDCS_VERSION || dlen < 4u) return false;
    *out_off = doff;
    *out_len = dlen;
    return true;
}

static bool decode_cdcs_dir(
    const uint8_t *db, size_t dlen, cddb_cdcs_meta_t **out_meta, size_t *out_len) {
    *out_meta = NULL;
    *out_len = 0u;
    if (!db || dlen < 4u) return false;
    size_t p = 0u;
    uint32_t ecrc = 0u;
    if (!cddb_read_u32(db, dlen, &p, &ecrc)) return false;
    if (cddb_crc32_ieee(db + 4u, dlen - 4u) != ecrc) return false;
    uint32_t cnt = 0u;
    if (!cddb_read_u32(db, dlen, &p, &cnt) || (size_t)cnt > dlen - p) return false;
    cddb_cdcs_meta_t *arr = cnt ? (cddb_cdcs_meta_t *)calloc((size_t)cnt, sizeof(cddb_cdcs_meta_t)) : NULL;
    if (cnt && !arr) return false;
    for (uint32_t i = 0; i < cnt; i++) {
        const uint8_t *np = NULL;
        size_t nl = 0u;
        if (!cddb_read_bytes(db, dlen, &p, &np, &nl) || p >= dlen) { cddb_cdcs_meta_free(arr, i); return false; }
        uint8_t kraw = db[p++];
        if (kraw > (uint8_t)CDDB_CDCS_DICT) { cddb_cdcs_meta_free(arr, i); return false; }
        uint64_t off = 0ULL;
        uint32_t blen = 0u, scrc = 0u;
        if (!cddb_read_u64(db, dlen, &p, &off) ||
            !cddb_read_u32(db, dlen, &p, &blen) ||
            !cddb_read_u32(db, dlen, &p, &scrc)) {
            cddb_cdcs_meta_free(arr, i); return false;
        }
        char *nm = (char *)malloc(nl + 1u);
        if (!nm) { cddb_cdcs_meta_free(arr, i); return false; }
        if (nl > 0u) memcpy(nm, np, nl);
        nm[nl] = '\0';
        arr[i] = (cddb_cdcs_meta_t){ nm, (cddb_cdcs_kind_t)kraw, off, blen, scrc };
    }
    if (p != dlen) { cddb_cdcs_meta_free(arr, cnt); return false; }
    *out_meta = arr;
    *out_len = cnt;
    return true;
}

void cddb_cdcs_meta_free(cddb_cdcs_meta_t *meta, size_t len) {
    if (!meta) return;
    for (size_t i = 0; i < len; i++) free(meta[i].name);
    free(meta);
}

bool cddb_snapshot_read_directory(
    cddb_fs_t *fs, const char *path, cddb_cdcs_meta_t **out_meta, size_t *out_len) {
    if (!fs || !path || !out_meta || !out_len) return false;
    cddb_buf_t hdr, dir;
    if (!fs->read_range(fs, path, 0ULL, CDDB_CDCS_HEADER_LEN, &hdr)) return false;
    uint64_t doff = 0ULL;
    uint32_t dlen = 0u;
    bool ok = parse_cdcs_header(hdr.data, hdr.len, &doff, &dlen);
    cddb_buf_destroy(&hdr);
    if (!ok || !fs->read_range(fs, path, doff, (size_t)dlen, &dir)) return false;
    ok = decode_cdcs_dir(dir.data, dir.len, out_meta, out_len);
    cddb_buf_destroy(&dir);
    return ok;
}

static bool load_cdcs_section(
    cddb_fs_t *fs, const char *path, const char *name, cddb_cdcs_kind_t kind, cddb_buf_t *out) {
    cddb_cdcs_meta_t *meta = NULL;
    size_t n = 0u;
    if (!cddb_snapshot_read_directory(fs, path, &meta, &n)) return false;
    bool found = false;
    cddb_cdcs_meta_t target = {0};
    for (size_t i = 0; i < n; i++) {
        if (meta[i].kind == kind && strcmp(meta[i].name, name) == 0) { target = meta[i]; found = true; break; }
    }
    bool ok = found && fs->read_range(fs, path, target.offset, (size_t)target.byte_len, out) &&
              (cddb_crc32_ieee(out->data, out->len) == target.crc32);
    if (!ok) cddb_buf_destroy(out);
    cddb_cdcs_meta_free(meta, n);
    return ok;
}

bool cddb_snapshot_load_u32_column(cddb_fs_t *fs, const char *path, const char *name, cddb_col_t *out) {
    cddb_buf_t raw;
    cddb_buf_init(&raw);
    if (!load_cdcs_section(fs, path, name, CDDB_CDCS_INT_U32, &raw)) return false;
    size_t pos = 0u;
    bool ok = cddb_col_decode(raw.data, raw.len, &pos, CDDB_COL_U32, out) && (pos == raw.len);
    if (!ok) cddb_col_destroy(out);
    cddb_buf_destroy(&raw);
    return ok;
}

bool cddb_snapshot_load_dict_column(cddb_fs_t *fs, const char *path, const char *name, cddb_dict_col_t *out) {
    cddb_buf_t raw;
    cddb_buf_init(&raw);
    if (!load_cdcs_section(fs, path, name, CDDB_CDCS_DICT, &raw)) return false;
    size_t pos = 0u;
    bool ok = cddb_dict_col_decode(raw.data, raw.len, &pos, out) && (pos == raw.len);
    if (!ok) cddb_dict_col_destroy(out);
    cddb_buf_destroy(&raw);
    return ok;
}

/* Helpers to restore CDCS into cddb_table_t */
static bool decode_row_dir_into(const uint8_t *buf, size_t len, cddb_table_snap_t *snap) {
    size_t pos = 0u;
    uint64_t mlen = 0ULL, rlen = 0ULL, flen = 0ULL;
    if (!cddb_read_u64(buf, len, &pos, &mlen) || mlen > (len - pos) / 16u) return false;
    for (uint64_t i = 0; i < mlen; i++) {
        uint64_t eid = 0ULL, row = 0ULL;
        if (!cddb_read_u64(buf, len, &pos, &eid) || !cddb_read_u64(buf, len, &pos, &row) ||
            !cddb_sharded_idx_insert(&snap->entity_to_row, eid, row, 0ULL, NULL)) return false;
    }
    if (!cddb_read_u64(buf, len, &pos, &rlen) || rlen > (len - pos) / 8u) return false;
    for (uint64_t i = 0; i < rlen; i++) {
        uint64_t eid = 0ULL;
        if (!cddb_read_u64(buf, len, &pos, &eid) || !cddb_cow_u64_push(&snap->row_to_entity, eid)) return false;
    }
    if (!cddb_read_u64(buf, len, &pos, &flen) || flen > (len - pos) / 8u) return false;
    for (uint64_t i = 0; i < flen; i++) {
        uint64_t r = 0ULL;
        if (!cddb_read_u64(buf, len, &pos, &r) || !cddb_cow_u64_push(&snap->free_rows, r)) return false;
    }
    return pos == len;
}

bool cddb_snapshot_load_into_table(
    cddb_fs_t *fs, const char *path, cddb_table_t *table, size_t *out_live) {
    if (!fs || !path || !table) return false;
    cddb_buf_t file;
    if (!fs->read_all(fs, path, &file)) return false;
    uint64_t doff = 0ULL;
    uint32_t dlen = 0u;
    if (!parse_cdcs_header(file.data, file.len, &doff, &dlen) ||
        doff > file.len || (size_t)dlen > file.len - (size_t)doff) {
        cddb_buf_destroy(&file);
        return false;
    }
    cddb_cdcs_meta_t *meta = NULL;
    size_t nm = 0u;
    if (!decode_cdcs_dir(file.data + (size_t)doff, (size_t)dlen, &meta, &nm)) {
        cddb_buf_destroy(&file);
        return false;
    }

    cddb_table_snap_t *snap = cddb_table_snap_new();
    if (!snap) { cddb_cdcs_meta_free(meta, nm); cddb_buf_destroy(&file); return false; }

    bool saw_dir = false, ok = true;
    for (size_t i = 0; i < nm && ok; i++) {
        if (meta[i].offset > file.len || (size_t)meta[i].byte_len > file.len - (size_t)meta[i].offset) { ok = false; break; }
        const uint8_t *sec = file.data + (size_t)meta[i].offset;
        size_t slen = (size_t)meta[i].byte_len;
        if (cddb_crc32_ieee(sec, slen) != meta[i].crc32) { ok = false; break; }
        size_t pos = 0u;
        if (meta[i].kind == CDDB_CDCS_ROW_DIR) {
            saw_dir = true;
            ok = decode_row_dir_into(sec, slen, snap);
        } else if (meta[i].kind == CDDB_CDCS_INT_U32) {
            cddb_col_t col;
            ok = cddb_col_decode(sec, slen, &pos, CDDB_COL_U32, &col) && (pos == slen) && cddb_table_snap_attach_col(snap, meta[i].name, col);
        } else if (meta[i].kind == CDDB_CDCS_STR) {
            cddb_col_t col;
            ok = cddb_col_decode(sec, slen, &pos, CDDB_COL_STR, &col) && (pos == slen) && cddb_table_snap_attach_col(snap, meta[i].name, col);
        } else if (meta[i].kind == CDDB_CDCS_BLOB) {
            cddb_col_t col;
            ok = cddb_col_decode(sec, slen, &pos, CDDB_COL_BLOB, &col) && (pos == slen) && cddb_table_snap_attach_col(snap, meta[i].name, col);
        } else if (meta[i].kind == CDDB_CDCS_DICT) {
            cddb_dict_col_t dc;
            if (!cddb_dict_col_decode(sec, slen, &pos, &dc) || pos != slen) { ok = false; break; }
            cddb_col_t scol;
            cddb_col_init(&scol, CDDB_COL_STR);
            for (size_t r = 0; r < dc.codes.len && ok; r++) {
                const char *s = cddb_dict_col_get(&dc, r);
                if (s) ok = cddb_col_set_str(&scol, r, s);
            }
            cddb_dict_col_destroy(&dc);
            if (ok) ok = cddb_table_snap_attach_col(snap, meta[i].name, scol);
            else cddb_col_destroy(&scol);
        }
    }
    cddb_cdcs_meta_free(meta, nm);
    cddb_buf_destroy(&file);
    size_t live = snap->entity_to_row.len;
    if (!ok || !saw_dir || !cddb_table_replace_snapshot(table, snap)) {
        cddb_table_snap_destroy(snap);
        return false;
    }
    if (out_live) *out_live = live;
    return true;
}
