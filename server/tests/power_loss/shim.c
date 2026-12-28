/*
 * Records what a power loss would leave of $PL_ROOT and the files below it, and
 * cuts the power at a chosen write step. Loaded with LD_PRELOAD into the real
 * server binary (see mod.rs, which builds the surviving directory).
 *
 * The model is the strictest one POSIX allows:
 *   - a file's content survives as it was at its last fsync/fdatasync;
 *   - a name (create, rename, unlink) survives only once its directory was
 *     fsynced;
 *   - everything else is lost.
 *
 * In $PL_SHADOW:
 *   data/<inode>  the content at the last file sync
 *   dirs/<inode>  the entries at the last directory sync: "f|d <inode> <name>"
 *   pins/<inode>  a hard link, so that the inode number is not used again;
 *                 statx (what Rust's std calls) leaves it out of the link count
 *   steps         every step that made something durable: "file|name <name>"
 *   cut           written when the power was cut
 *
 * $PL_CUT is "<step> <name> <n>": die at the n-th step of this process that
 * concerns <name> (a trailing '*' matches a prefix). The steps are
 * file-before, file-after (around the sync of the file), name-before and
 * name-after (around the sync of the directory that makes the name durable).
 * $PL_LIE names a file whose directory syncs report success but do nothing.
 */
#define _GNU_SOURCE
#include <dirent.h>
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <pthread.h>
#include <signal.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/sysmacros.h>
#include <unistd.h>

static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
static int cut_seen;

struct entry {
    char type;
    unsigned long long ino;
    char name[NAME_MAX + 1];
};
struct listing {
    struct entry *entries;
    size_t n;
};

/* A fault of the harness must never look like a passing test. */
static void broken(const char *what) {
    fprintf(stderr, "power-loss shim: %s: %s\n", what, strerror(errno));
    abort();
}

static void path_in_shadow(char *out, const char *fmt, ...) {
    int n = snprintf(out, PATH_MAX, "%s/", getenv("PL_SHADOW"));
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(out + n, PATH_MAX - n, fmt, ap);
    va_end(ap);
}

static void note(const char *file, const char *kind, const char *name) {
    char path[PATH_MAX], line[NAME_MAX + 16];
    path_in_shadow(path, "%s", file);
    int fd = open(path, O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0600);
    int n = snprintf(line, sizeof line, "%s %s\n", kind, name);
    if (fd < 0 || write(fd, line, n) != n) broken("note");
    close(fd);
}

static int matches(const char *pattern, const char *name) {
    size_t n = strlen(pattern);
    if (n && pattern[n - 1] == '*') return strncmp(pattern, name, n - 1) == 0;
    return strcmp(pattern, name) == 0;
}

static int cut_at(const char *step, const char *name) {
    char wanted[32], pattern[NAME_MAX + 1];
    int nth;
    const char *cut = getenv("PL_CUT");
    if (!cut || !*cut) return 0;
    if (sscanf(cut, "%31s %255s %d", wanted, pattern, &nth) != 3) broken("PL_CUT");
    return strcmp(step, wanted) == 0 && matches(pattern, name) && ++cut_seen == nth;
}

/* Called with the lock held, so that no other thread makes anything durable. */
static void power_off(const char *step, const char *name) {
    note("cut", step, name);
    kill(getpid(), SIGKILL);
    for (;;) pause();
}

static void pin(const char *from, unsigned long long ino) {
    char to[PATH_MAX];
    path_in_shadow(to, "pins/%llu", ino);
    if (linkat(AT_FDCWD, from, AT_FDCWD, to, AT_SYMLINK_FOLLOW) && errno != EEXIST &&
        errno != ENOENT)
        broken("pin");
}

static void sync_file(const char *self, const char *name, unsigned long long ino) {
    char tmp[PATH_MAX], to[PATH_MAX], buf[65536];
    if (cut_at("file-before", name)) power_off("file-before", name);
    pin(self, ino);
    path_in_shadow(tmp, "data/%llu.tmp", ino);
    path_in_shadow(to, "data/%llu", ino);
    int in = open(self, O_RDONLY | O_CLOEXEC);
    int out = open(tmp, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0600);
    if (in < 0 || out < 0) broken("open a synced file");
    ssize_t n;
    while ((n = read(in, buf, sizeof buf)) > 0)
        if (write(out, buf, n) != n) broken("copy a synced file");
    if (n < 0) broken("read a synced file");
    close(in);
    close(out);
    if (rename(tmp, to)) broken("record a synced file");
    note("steps", "file", name);
    if (cut_at("file-after", name)) power_off("file-after", name);
}

static struct entry *add(struct listing *l) {
    l->entries = realloc(l->entries, (l->n + 1) * sizeof *l->entries);
    if (!l->entries) broken("realloc");
    return &l->entries[l->n++];
}

static struct listing durable_listing(const char *path) {
    struct listing l = {0};
    struct entry e;
    FILE *f = fopen(path, "re");
    if (!f) return l;
    while (fscanf(f, "%c %llu %255[^\n]\n", &e.type, &e.ino, e.name) == 3) *add(&l) = e;
    fclose(f);
    return l;
}

static struct listing current_listing(const char *dir) {
    struct listing l = {0};
    char path[PATH_MAX + NAME_MAX + 2];
    struct dirent *d;
    struct stat st;
    DIR *open_dir = opendir(dir);
    if (!open_dir) broken("list a synced directory");
    while ((d = readdir(open_dir))) {
        if (!strcmp(d->d_name, ".") || !strcmp(d->d_name, "..")) continue;
        snprintf(path, sizeof path, "%s/%s", dir, d->d_name);
        if (lstat(path, &st)) continue;
        struct entry *e = add(&l);
        e->type = S_ISDIR(st.st_mode) ? 'd' : 'f';
        e->ino = st.st_ino;
        strcpy(e->name, d->d_name);
        if (e->type == 'f') pin(path, e->ino);
    }
    closedir(open_dir);
    return l;
}

static int holds(const struct listing *l, const struct entry *e) {
    for (size_t i = 0; i < l->n; i++)
        if (l->entries[i].ino == e->ino && !strcmp(l->entries[i].name, e->name)) return 1;
    return 0;
}

/* The names whose entry differs between the two, each once. */
static struct listing changes(const struct listing *was, const struct listing *is) {
    struct listing out = {0};
    for (size_t i = 0; i < is->n; i++)
        if (!holds(was, &is->entries[i])) *add(&out) = is->entries[i];
    for (size_t i = 0; i < was->n; i++) {
        int known = holds(is, &was->entries[i]);
        for (size_t j = 0; !known && j < out.n; j++)
            known = !strcmp(out.entries[j].name, was->entries[i].name);
        if (!known) *add(&out) = was->entries[i];
    }
    return out;
}

static void sync_dir(const char *dir, unsigned long long ino) {
    char path[PATH_MAX], tmp[PATH_MAX];
    path_in_shadow(path, "dirs/%llu", ino);
    path_in_shadow(tmp, "dirs/%llu.tmp", ino);
    struct listing was = durable_listing(path), is = current_listing(dir);
    struct listing changed = changes(&was, &is);
    const char *lie = getenv("PL_LIE");
    int lied = 0;
    for (size_t i = 0; i < changed.n; i++) {
        const char *name = changed.entries[i].name;
        if (cut_at("name-before", name)) power_off("name-before", name);
        lied |= lie && matches(lie, name);
    }
    if (!lied) {
        FILE *f = fopen(tmp, "we");
        if (!f) broken("record a synced directory");
        for (size_t i = 0; i < is.n; i++)
            fprintf(f, "%c %llu %s\n", is.entries[i].type, is.entries[i].ino, is.entries[i].name);
        if (fclose(f) || rename(tmp, path)) broken("record a synced directory");
        for (size_t i = 0; i < changed.n; i++) note("steps", "name", changed.entries[i].name);
        for (size_t i = 0; i < changed.n; i++) {
            const char *name = changed.entries[i].name;
            if (cut_at("name-after", name)) power_off("name-after", name);
        }
    }
    free(was.entries);
    free(is.entries);
    free(changed.entries);
}

/* Whether the sync of fd was simulated; other files are synced for real. */
static int simulated(int fd) {
    char self[64], path[PATH_MAX];
    const char *root = getenv("PL_ROOT");
    struct stat st;
    if (!root || !getenv("PL_SHADOW")) return 0;
    snprintf(self, sizeof self, "/proc/self/fd/%d", fd);
    ssize_t n = readlink(self, path, sizeof path - 1);
    if (n < 0 || fstat(fd, &st)) return 0;
    path[n] = 0;
    size_t len = strlen(root);
    if (strncmp(path, root, len) || (path[len] && path[len] != '/')) return 0;
    pthread_mutex_lock(&lock);
    if (S_ISDIR(st.st_mode)) {
        sync_dir(self, st.st_ino);
    } else if (S_ISREG(st.st_mode) && st.st_nlink > 0) {
        sync_file(self, strrchr(path, '/') + 1, st.st_ino);
    }
    pthread_mutex_unlock(&lock);
    return 1;
}

int fsync(int fd) {
    static int (*real)(int);
    if (simulated(fd)) return 0;
    if (!real) real = (int (*)(int))dlsym(RTLD_NEXT, "fsync");
    return real(fd);
}

int fdatasync(int fd) {
    static int (*real)(int);
    if (simulated(fd)) return 0;
    if (!real) real = (int (*)(int))dlsym(RTLD_NEXT, "fdatasync");
    return real(fd);
}

/* Whether the shim holds a pin of this very file. */
static int pinned(const struct statx *st) {
    char pin_path[PATH_MAX];
    struct stat pin_st;
    path_in_shadow(pin_path, "pins/%llu", (unsigned long long)st->stx_ino);
    return lstat(pin_path, &pin_st) == 0 && pin_st.st_ino == st->stx_ino &&
           pin_st.st_dev == makedev(st->stx_dev_major, st->stx_dev_minor);
}

/* The server refuses a base copy whose files have a second hard link, and must
 * not see the pin as one. Only the pin is left out: any other link counts. */
int statx(int dir, const char *restrict path, int flags, unsigned int mask,
          struct statx *restrict st) {
    static int (*real)(int, const char *restrict, int, unsigned int, struct statx *restrict);
    unsigned long long known = 0;
    if (!real)
        real = (int (*)(int, const char *restrict, int, unsigned int,
                        struct statx *restrict))dlsym(RTLD_NEXT, "statx");
    for (;;) {
        int rc = real(dir, path, flags, mask, st);
        if (rc || !getenv("PL_SHADOW") || !S_ISREG(st->stx_mode) ||
            !(st->stx_mask & STATX_NLINK) || !(st->stx_mask & STATX_INO))
            return rc;
        /* A pin is never removed, so a count read after it was seen has it. A
         * count read before may not: another thread may pin the file now. */
        if (known && known == st->stx_ino) {
            st->stx_nlink--;
            return 0;
        }
        if (!pinned(st)) return 0;
        known = st->stx_ino;
    }
}

/* A new directory may get the inode number of a removed one, whose recorded
 * entries it must not inherit (a directory cannot be pinned by a hard link). */
int mkdir(const char *path, mode_t mode) {
    static int (*real)(const char *, mode_t);
    char recorded[PATH_MAX];
    struct stat st;
    if (!real) real = (int (*)(const char *, mode_t))dlsym(RTLD_NEXT, "mkdir");
    int rc = real(path, mode);
    if (rc == 0 && getenv("PL_SHADOW") && lstat(path, &st) == 0) {
        path_in_shadow(recorded, "dirs/%llu", (unsigned long long)st.st_ino);
        unlink(recorded);
    }
    return rc;
}
