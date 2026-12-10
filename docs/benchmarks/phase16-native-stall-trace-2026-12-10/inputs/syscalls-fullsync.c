/* Disposable arm64 macOS libc boundary trace. No buffers are copied. */
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <sys/event.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <time.h>
#include <unistd.h>

#define TRACE_VERSION 1
#define RING_RECORDS (1u << 21)
#define ACTIVE_RECORDS 512u
#define INCOMPLETE (UINT64_C(1) << 63)

enum operation {
    OP_FSYNC = 1, OP_PREAD, OP_PWRITE, OP_KEVENT, OP_KEVENT64,
    OP_READ, OP_WRITE, OP_SEND, OP_RECV, OP_SENDMSG, OP_RECVMSG,
    OP_READV, OP_WRITEV, OP_ACCEPT, OP_CONNECT, OP_MUTEX_LOCK,
    OP_COND_WAIT, OP_COND_TIMEDWAIT, OP_COND_TIMEDWAIT_RELATIVE, OP_FULLFSYNC
};

struct record {
    _Atomic uint64_t sequence;
    uint64_t enter_ns;
    uint64_t exit_ns;
    uint64_t thread_id;
    uint64_t pthread_token;
    int64_t argument;
    int64_t count;
    int64_t result;
    uint32_t operation;
    int32_t error;
};

struct header {
    char magic[8];
    uint32_t version;
    uint32_t header_size;
    uint32_t record_size;
    uint32_t ring_records;
    uint32_t active_records;
    uint32_t process_id;
    uint64_t origin_ns;
    _Atomic uint64_t next;
    _Atomic uint32_t next_thread;
    _Atomic uint32_t freeze;
    _Atomic uint64_t dropped;
    char reserved[64];
};

_Static_assert(sizeof(struct record) == 72, "record decoder layout");
_Static_assert(sizeof(struct header) == 128, "header decoder layout");
_Static_assert(__builtin_offsetof(struct header, freeze) == 52, "freeze offset");

static struct header *trace;
static struct record *active;
static struct record *ring;
static _Thread_local bool tracing;
static _Thread_local uint64_t thread_id;
static _Thread_local uint64_t pthread_token;
static _Thread_local uint32_t active_index = UINT32_MAX;
static _Thread_local uint64_t active_generation;

__attribute__((constructor))
static void configure(void) {
    const char *path = getenv("RELAY_DIAG_SYSCALL_TRACE");
    if (!path || !*path)
        return;
    const size_t size = sizeof(struct header) +
        (RING_RECORDS + ACTIVE_RECORDS) * sizeof(struct record);
    int fd = open(path, O_RDWR | O_CLOEXEC | O_CREAT | O_EXCL, 0600);
    if (fd < 0)
        return;
    void *mapping = MAP_FAILED;
    if (ftruncate(fd, (off_t)size) == 0)
        mapping = mmap(NULL, size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    close(fd);
    if (mapping == MAP_FAILED) {
        unlink(path);
        return;
    }
    struct header *header = mapping;
    header->version = TRACE_VERSION;
    header->header_size = sizeof(*header);
    header->record_size = sizeof(struct record);
    header->ring_records = RING_RECORDS;
    header->active_records = ACTIVE_RECORDS;
    header->process_id = getpid();
    header->origin_ns = clock_gettime_nsec_np(CLOCK_UPTIME_RAW);
    memcpy(header->magic, "RELAYSC1", sizeof(header->magic));
    active = (struct record *)(header + 1);
    ring = active + ACTIVE_RECORDS;
    trace = header;
}

static void fields(struct record *r, uint64_t enter, uint64_t exit,
                   uint32_t op, int64_t arg, int64_t count, int64_t result,
                   int error) {
    r->enter_ns = enter;
    r->exit_ns = exit;
    r->thread_id = thread_id;
    r->pthread_token = pthread_token;
    r->argument = arg;
    r->count = count;
    r->result = result;
    r->operation = op;
    r->error = error;
}

static uint64_t enter_call(uint32_t op, int64_t arg, int64_t count) {
    if (!trace || tracing || atomic_load_explicit(&trace->freeze, memory_order_relaxed))
        return 0;
    tracing = true;
    if (!thread_id) {
        int original_errno = errno;
        pthread_threadid_np(NULL, &thread_id);
        pthread_token = (uintptr_t)pthread_self();
        active_index = atomic_fetch_add_explicit(&trace->next_thread, 1, memory_order_relaxed);
        errno = original_errno;
    }
    uint64_t now = clock_gettime_nsec_np(CLOCK_UPTIME_RAW);
    if (active_index < ACTIVE_RECORDS) {
        struct record *r = active + active_index;
        uint64_t id = ++active_generation;
        atomic_store_explicit(&r->sequence, id | INCOMPLETE, memory_order_relaxed);
        fields(r, now, 0, op, arg, count, 0, 0);
        atomic_store_explicit(&r->sequence, id, memory_order_release);
    }
    return now;
}

static void leave_call(uint64_t entered, uint32_t op, int64_t arg, int64_t count,
                       int64_t result, int error) {
    if (!entered)
        return;
    uint64_t now = clock_gettime_nsec_np(CLOCK_UPTIME_RAW);
    if (!atomic_load_explicit(&trace->freeze, memory_order_relaxed)) {
        if (active_index < ACTIVE_RECORDS)
            atomic_store_explicit(&active[active_index].sequence, 0, memory_order_release);
        /* Undefeated mutex locks are far more common than I/O boundaries. */
        if (op != OP_MUTEX_LOCK || now - entered >= 50000 || result != 0) {
            uint64_t id = atomic_fetch_add_explicit(&trace->next, 1, memory_order_relaxed) + 1;
            struct record *r = ring + ((id - 1) & (RING_RECORDS - 1));
            uint64_t prior = atomic_load_explicit(&r->sequence, memory_order_relaxed);
            if ((prior & INCOMPLETE) ||
                !atomic_compare_exchange_strong_explicit(&r->sequence, &prior, id | INCOMPLETE,
                                                         memory_order_acquire, memory_order_relaxed)) {
                atomic_fetch_add_explicit(&trace->dropped, 1, memory_order_relaxed);
            } else {
                fields(r, entered, now, op, arg, count, result, error);
                atomic_store_explicit(&r->sequence, id, memory_order_release);
            }
        }
    }
    tracing = false;
}

#define INTERPOSE(replacement, original)                                           \
    __attribute__((used, section("__DATA,__interpose")))                            \
    static const struct { const void *replacement_ptr; const void *original_ptr; }  \
        link_##original = {(const void *)(uintptr_t)&replacement,                  \
                           (const void *)(uintptr_t)&original}

#define INTERPOSE_CALL(type, fn, op, signature, call, arg0, arg1, is_pthread)       \
    static type relay_##fn signature {                                            \
        int64_t argument = (int64_t)(arg0);                                       \
        int64_t count = (int64_t)(arg1);                                          \
        int initial_errno = errno;                                                \
        uint64_t entered = enter_call(op, argument, count);                       \
        errno = initial_errno;                                                    \
        type result = fn call;                                                    \
        int saved_errno = errno;                                                  \
        leave_call(entered, op, argument, count, result,                           \
                   (is_pthread) ? (int)result : (result < 0 ? saved_errno : 0));  \
        errno = saved_errno;                                                      \
        return result;                                                            \
    }                                                                             \
    INTERPOSE(relay_##fn, fn)

INTERPOSE_CALL(int, fsync, OP_FSYNC, (int fd), (fd), fd, 0, false);
INTERPOSE_CALL(ssize_t, pread, OP_PREAD,
               (int fd, void *buffer, size_t size, off_t offset),
               (fd, buffer, size, offset), fd, size, false);
INTERPOSE_CALL(ssize_t, pwrite, OP_PWRITE,
               (int fd, const void *buffer, size_t size, off_t offset),
               (fd, buffer, size, offset), fd, size, false);
INTERPOSE_CALL(int, kevent, OP_KEVENT,
               (int fd, const struct kevent *changes, int nchanges,
                struct kevent *events, int nevents, const struct timespec *timeout),
               (fd, changes, nchanges, events, nevents, timeout), fd, nevents, false);
INTERPOSE_CALL(int, kevent64, OP_KEVENT64,
               (int fd, const struct kevent64_s *changes, int nchanges,
                struct kevent64_s *events, int nevents, unsigned int flags,
                const struct timespec *timeout),
               (fd, changes, nchanges, events, nevents, flags, timeout), fd, nevents, false);
INTERPOSE_CALL(ssize_t, read, OP_READ, (int fd, void *buffer, size_t size),
               (fd, buffer, size), fd, size, false);
INTERPOSE_CALL(ssize_t, write, OP_WRITE, (int fd, const void *buffer, size_t size),
               (fd, buffer, size), fd, size, false);
INTERPOSE_CALL(ssize_t, send, OP_SEND, (int fd, const void *buffer, size_t size, int flags),
               (fd, buffer, size, flags), fd, size, false);
INTERPOSE_CALL(ssize_t, recv, OP_RECV, (int fd, void *buffer, size_t size, int flags),
               (fd, buffer, size, flags), fd, size, false);
INTERPOSE_CALL(ssize_t, sendmsg, OP_SENDMSG, (int fd, const struct msghdr *message, int flags),
               (fd, message, flags), fd, flags, false);
INTERPOSE_CALL(ssize_t, recvmsg, OP_RECVMSG, (int fd, struct msghdr *message, int flags),
               (fd, message, flags), fd, flags, false);
INTERPOSE_CALL(ssize_t, readv, OP_READV, (int fd, const struct iovec *vectors, int vector_count),
               (fd, vectors, vector_count), fd, vector_count, false);
INTERPOSE_CALL(ssize_t, writev, OP_WRITEV, (int fd, const struct iovec *vectors, int vector_count),
               (fd, vectors, vector_count), fd, vector_count, false);
INTERPOSE_CALL(int, accept, OP_ACCEPT,
               (int fd, struct sockaddr *address, socklen_t *size),
               (fd, address, size), fd, 0, false);
INTERPOSE_CALL(int, connect, OP_CONNECT,
               (int fd, const struct sockaddr *address, socklen_t size),
               (fd, address, size), fd, size, false);
INTERPOSE_CALL(int, pthread_mutex_lock, OP_MUTEX_LOCK, (pthread_mutex_t *lock),
               (lock), (uintptr_t)lock, 0, true);
INTERPOSE_CALL(int, pthread_cond_wait, OP_COND_WAIT,
               (pthread_cond_t *condition, pthread_mutex_t *lock),
               (condition, lock), (uintptr_t)condition, (uintptr_t)lock, true);
INTERPOSE_CALL(int, pthread_cond_timedwait, OP_COND_TIMEDWAIT,
               (pthread_cond_t *condition, pthread_mutex_t *lock, const struct timespec *deadline),
               (condition, lock, deadline), (uintptr_t)condition, (uintptr_t)lock, true);
INTERPOSE_CALL(int, pthread_cond_timedwait_relative_np, OP_COND_TIMEDWAIT_RELATIVE,
               (pthread_cond_t *condition, pthread_mutex_t *lock, const struct timespec *timeout),
               (condition, lock, timeout), (uintptr_t)condition, (uintptr_t)lock, true);

/*
 * Darwin arm64 passes anonymous variadic arguments on the stack. The ordinary
 * fcntl calls tail-branch untouched. F_FULLFSYNC has no documented third
 * argument, but we still copy the word for callers that supply one.
 */
#if !defined(__APPLE__) || !defined(__aarch64__)
#error "fcntl interposition requires the macOS arm64 ABI"
#endif

__attribute__((used, visibility("hidden")))
uint64_t relay_fullsync_enter(int fd) {
    int saved = errno;
    uint64_t entered = enter_call(OP_FULLFSYNC, fd, F_FULLFSYNC);
    errno = saved;
    return entered;
}

__attribute__((used, visibility("hidden")))
void relay_fullsync_leave(uint64_t entered, int fd, int result) {
    int saved = errno;
    leave_call(entered, OP_FULLFSYNC, fd, F_FULLFSYNC, result, result < 0 ? saved : 0);
    errno = saved;
}

#define STRING_LITERAL_INNER(x) #x
#define STRING_LITERAL(x) STRING_LITERAL_INNER(x)

__asm__(
    ".p2align 2\n"
    ".private_extern _relay_fcntl\n"
    "_relay_fcntl:\n"
    ".cfi_startproc\n"
    "cmp w1, #" STRING_LITERAL(F_FULLFSYNC) "\n"
    "b.eq 1f\n"
    "b _fcntl\n"
    "1:\n"
    "sub sp, sp, #80\n"
    ".cfi_def_cfa_offset 80\n"
    "stp x29, x30, [sp, #64]\n"
    ".cfi_offset x29, -16\n"
    ".cfi_offset x30, -8\n"
    "add x29, sp, #64\n"
    "stp x19, x20, [sp, #48]\n"
    ".cfi_offset x19, -32\n"
    ".cfi_offset x20, -24\n"
    "stp x21, x22, [sp, #32]\n"
    ".cfi_offset x21, -48\n"
    ".cfi_offset x22, -40\n"
    "ldr x9, [sp, #80]\n"
    "str x9, [sp]\n"
    "mov w19, w0\n"
    "mov w20, w1\n"
    "bl _relay_fullsync_enter\n"
    "mov x21, x0\n"
    "mov w0, w19\n"
    "mov w1, w20\n"
    "bl _fcntl\n"
    "mov w22, w0\n"
    "mov w2, w0\n"
    "mov w1, w19\n"
    "mov x0, x21\n"
    "bl _relay_fullsync_leave\n"
    "mov w0, w22\n"
    "ldp x21, x22, [sp, #32]\n"
    "ldp x19, x20, [sp, #48]\n"
    "ldp x29, x30, [sp, #64]\n"
    "add sp, sp, #80\n"
    ".cfi_def_cfa_offset 0\n"
    "ret\n"
    ".cfi_endproc\n"
);

extern int relay_fcntl(int fd, int cmd, ...) __attribute__((visibility("hidden")));
INTERPOSE(relay_fcntl, fcntl);
