#include <inttypes.h>
#include <libproc.h>
#include <pthread.h>
#include <stdio.h>
#include <sys/proc_info.h>
#include <unistd.h>

static _Atomic uintptr_t ready;

static void *worker(void *unused) {
    (void)unused;
    pthread_setname_np("token-check-worker");
    ready = (uintptr_t)pthread_self();
    sleep(2);
    return NULL;
}

int main(void) {
    pthread_setname_np("token-check-main");
    pthread_t p;
    pthread_create(&p, NULL, worker, NULL);
    while (!ready) usleep(1000);
    uint64_t ids[8];
    int n = proc_pidinfo(getpid(), PROC_PIDLISTTHREADS, 0, ids, sizeof(ids));
    for (int i = 0; i < n / (int)sizeof(*ids); ++i) {
        struct proc_threadinfo info;
        if (proc_pidinfo(getpid(), PROC_PIDTHREADINFO, ids[i], &info, sizeof(info)) != sizeof(info)) continue;
        uint64_t token = info.pth_name[12] == 'm' ? (uintptr_t)pthread_self() : ready;
        printf("%s pthread=%" PRIu64 " libproc=%" PRIu64 " offset=%" PRId64 "\n",
               info.pth_name, token, ids[i], (int64_t)(ids[i] - token));
    }
    pthread_join(p,NULL);
}
