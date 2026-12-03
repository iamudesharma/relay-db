// Run only with the standalone sync_contract executable. Interpose the
// Darwin syscall stubs without changing their return values or arguments.
#define _DARWIN_C_SOURCE
#include <fcntl.h>
#include <stdatomic.h>
#include <stdio.h>
#include <unistd.h>

_Static_assert(F_FULLFSYNC == 51, "F_FULLFSYNC command consumed by assembly");
static _Atomic unsigned all, device;

__attribute__((visibility("hidden"))) void relay_record_fullsync(void) {
    atomic_fetch_add_explicit(&device, 1, memory_order_relaxed);
}

static int relay_fsync(int fd) {
    atomic_fetch_add_explicit(&all, 1, memory_order_relaxed);
    return fsync(fd);
}

// fcntl is variadic. Forward the original registers and untouched stack to
// the Darwin stub so the caller's argument shape remains intact.
extern int relay_trace_fcntl(int, int, ...);

#define INTERPOSE(replacement, original)                                      \
    __attribute__((used, section("__DATA,__interpose")))                      \
    static const struct { const void *new_fn; const void *old_fn; }             \
    pair_##original = {(const void *)&replacement, (const void *)&original}

INTERPOSE(relay_fsync, fsync);
INTERPOSE(relay_trace_fcntl, fcntl);

__attribute__((destructor)) static void finish(void) {
    fprintf(stderr,
            "{\"darwin_dispatch\":{\"fsync\":%u,\"fcntl_F_FULLFSYNC\":%u}}\n",
            atomic_load(&all), atomic_load(&device));
}
