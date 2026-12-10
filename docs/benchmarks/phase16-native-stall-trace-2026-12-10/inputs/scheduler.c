#include <inttypes.h>
#include <libproc.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/proc_info.h>
#include <time.h>

enum { TICK_COUNT = 4096, THREADS = 96 };
struct Thread {
    uint64_t tid, at, cpu_user, cpu_system;
    int state, flags, lane;
    char name[32];
};
struct Tick {
    uint64_t number, start, finish;
    unsigned count;
    struct Thread items[THREADS];
};
static struct Tick ticks[TICK_COUNT];
static volatile sig_atomic_t observing = 1;

static void stop(int signal_number) { (void)signal_number; observing = 0; }

static size_t threads_for(int pid, uint64_t threads[], size_t bytes) {
    int result = proc_pidinfo(pid, PROC_PIDLISTTHREADS, 0, threads, (int)bytes);
    return result > 0 ? (size_t)result / sizeof(*threads) : 0;
}

static void observe(struct Tick *tick, int lane, int pid, const uint64_t ids[], size_t count) {
    for (size_t i = 0; i < count && tick->count < THREADS; ++i) {
        struct proc_threadinfo info;
        if (proc_pidinfo(pid, PROC_PIDTHREADINFO, ids[i], &info, sizeof(info)) != sizeof(info)) {
            continue;
        }
        struct Thread *row = &tick->items[tick->count++];
        row->at = clock_gettime_nsec_np(CLOCK_UPTIME_RAW);
        row->tid = ids[i];
        row->cpu_user = info.pth_user_time;
        row->cpu_system = info.pth_system_time;
        row->state = info.pth_run_state;
        row->flags = info.pth_flags;
        row->lane = lane;
        for (size_t k = 0; k < sizeof(row->name); ++k) row->name[k] = info.pth_name[k];
    }
}

int main(int argc, char **argv) {
    if (argc != 3) return 2;
    if (signal(SIGTERM, stop) == SIG_ERR) return 3;
    int pids[] = {atoi(argv[1]), atoi(argv[2])};
    const struct timespec sleep = {.tv_nsec = 1500000};
    uint64_t ids[2][THREADS];
    size_t counts[2] = {0, 0};
    uint64_t total = 0;
    while (observing) {
        struct Tick *tick = &ticks[total % TICK_COUNT];
        tick->number = total;
        tick->start = clock_gettime_nsec_np(CLOCK_UPTIME_RAW);
        tick->count = 0;
        for (int lane = 0; lane < 2; ++lane) {
            if (total % 32 == 0) counts[lane] = threads_for(pids[lane], ids[lane], sizeof(ids[lane]));
            observe(tick, lane, pids[lane], ids[lane], counts[lane]);
        }
        tick->finish = clock_gettime_nsec_np(CLOCK_UPTIME_RAW);
        total++;
        nanosleep(&sleep, NULL);
    }
    static char buffer[256 * 1024];
    setvbuf(stdout, buffer, _IOFBF, sizeof(buffer));
    for (uint64_t i = total > TICK_COUNT ? total - TICK_COUNT : 0; i < total; ++i) {
        struct Tick *tick = &ticks[i % TICK_COUNT];
        unsigned counts_at_tick[2] = {0, 0};
        for (unsigned j = 0; j < tick->count; ++j) {
            const struct Thread *r = &tick->items[j];
            fprintf(stdout, "thread\t%" PRIu64 "\t%s\t%" PRIu64 "\t%" PRIu64 "\t%" PRIu64
                    "\t%" PRIu64 "\t%d\t%.*s\n", i, r->lane == 0 ? "client" : "server",
                    r->tid, r->at, r->cpu_user, r->cpu_system, r->state,
                    (int)sizeof(r->name), r->name);
            counts_at_tick[r->lane]++;
        }
        fprintf(stdout, "tick\t%" PRIu64 "\t%" PRIu64 "\t%" PRIu64 "\t%u\t%u\n",
                i, tick->start, tick->finish, counts_at_tick[0], counts_at_tick[1]);
    }
    return ferror(stdout) ? 1 : 0;
}
