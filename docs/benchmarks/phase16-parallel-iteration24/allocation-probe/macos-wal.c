#define _DARWIN_C_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

enum { SEGMENT_LEN = 16 * 1024 * 1024, HEADER_LEN = 40, MAX_PAYLOAD = 2 * 1024 * 1024 };

static void require(int ok, const char *details) {
    if (!ok) {
        perror(details);
        exit(1);
    }
}

static uint64_t time_ns(void) {
    return clock_gettime_nsec_np(CLOCK_UPTIME_RAW);
}

static void write_at(int fd, const char *buf, size_t bytes, off_t offset) {
    size_t done = 0;
    while (done < bytes) {
        ssize_t result = pwrite(fd, buf + done, bytes - done, offset + (off_t)done);
        if (result < 0 && errno == EINTR)
            continue;
        require(result > 0, "pwrite");
        done += (size_t)result;
    }
}

static void barrier(int fd) {
    int result = fcntl(fd, F_FULLFSYNC);
    while (result < 0 && errno == EINTR)
        result = fcntl(fd, F_FULLFSYNC);
    require(result == 0, "F_FULLFSYNC");
}

static struct stat info(int fd) {
    struct stat value;
    require(fstat(fd, &value) == 0, "fstat");
    return value;
}

static void check_size(struct stat stat, off_t expected) {
    if (stat.st_size != expected) {
        errno = EINVAL;
        require(0, "unexpected logical EOF");
    }
}

static int open_segment(const char *arm, const char *name, unsigned number, int preallocate) {
    static const char header[HEADER_LEN] = "APFS-WAL-PROBE";
    int fd = open(name, O_CREAT | O_EXCL | O_RDWR, 0600);
    require(fd >= 0, "create segment");
    write_at(fd, header, sizeof(header), 0);
    struct stat before = info(fd);
    check_size(before, HEADER_LEN);

    uint64_t allocation_ns = 0;
    int64_t reported = 0;
    if (preallocate) {
        fstore_t request = {
            .fst_flags = F_ALLOCATEALL,
            .fst_posmode = F_PEOFPOSMODE,
            .fst_length = SEGMENT_LEN,
        };
        uint64_t started = time_ns();
        require(fcntl(fd, F_PREALLOCATE, &request) == 0, "F_PREALLOCATE");
        allocation_ns = time_ns() - started;
        reported = request.fst_bytesalloc;
        require(reported >= SEGMENT_LEN, "F_PREALLOCATE size");
    }
    struct stat allocated = info(fd);
    check_size(allocated, HEADER_LEN);
    barrier(fd);
    require(close(fd) == 0, "close after create");
    fd = open(name, O_RDWR);
    require(fd >= 0, "reopen segment");
    struct stat reopened = info(fd);
    check_size(reopened, HEADER_LEN);
    if (preallocate)
        require(reopened.st_blocks * 512 >= SEGMENT_LEN, "preallocated blocks lost");
    fprintf(stderr, "%s,%u,%lld,%lld,%lld,%lld,%lld,%llu\n", arm, number,
            (long long)before.st_blocks, (long long)allocated.st_blocks,
            (long long)reopened.st_blocks, (long long)reopened.st_size,
            (long long)reported, (unsigned long long)allocation_ns);
    return fd;
}

static void close_segment(int fd, off_t end, char sentinel) {
    char actual = 0;
    check_size(info(fd), end);
    require(pread(fd, &actual, 1, end - 1) == 1 && actual == sentinel, "read committed end");
    require(close(fd) == 0, "close segment");
}

int main(int argc, char **argv) {
    if (argc != 3) return 2;
    FILE *source = fopen(argv[2], "r");
    require(source != NULL, "open payload sizes");
    size_t sizes[8192], count = 0, bytes;
    while (count < sizeof(sizes) / sizeof(*sizes) && fscanf(source, "%zu", &bytes) == 1) {
        require(bytes > 0 && bytes <= MAX_PAYLOAD, "payload size");
        sizes[count++] = bytes;
    }
    fclose(source);
    require(count > 0, "payload input");
    static char pattern[MAX_PAYLOAD];
    memset(pattern, 'a', sizeof(pattern));
    printf("arm,ordinal,segment,offset,payload_bytes,append_ns,physical_sync_ns\n");
    fprintf(stderr, "arm,segment,blocks_before,blocks_after_hint,blocks_reopened,eof_reopened,hint_bytes,hint_ns\n");
    const char *arms[] = {"A1", "B1", "B2", "A2"};
    for (size_t trial = 0; trial < sizeof(arms) / sizeof(*arms); ++trial) {
        unsigned number = 0;
        char name[4096];
        int len = snprintf(name, sizeof(name), "%s/%s", argv[1], arms[trial]);
        require(len >= 0 && (size_t)len < sizeof(name), "scratch filename");
        int fd = open_segment(arms[trial], name, number, arms[trial][0] == 'B');
        off_t offset = HEADER_LEN;
        char sentinel = 0;
        for (size_t i = 0; i < count; ++i) {
            bytes = sizes[i];
            if (offset + (off_t)bytes > SEGMENT_LEN) {
                close_segment(fd, offset, sentinel);
                require(unlink(name) == 0, "unlink disposable segment");
                fd = open_segment(arms[trial], name, ++number, arms[trial][0] == 'B');
                offset = HEADER_LEN;
            }
            sentinel = (char)('a' + i % 26);
            pattern[bytes - 1] = sentinel;
            uint64_t before = time_ns();
            write_at(fd, pattern, bytes, offset);
            uint64_t appended = time_ns();
            barrier(fd);
            uint64_t finished = time_ns();
            printf("%s,%zu,%u,%lld,%zu,%llu,%llu\n", arms[trial], i, number, (long long)offset, bytes,
                   (unsigned long long)(appended - before), (unsigned long long)(finished - appended));
            offset += (off_t)bytes;
        }
        close_segment(fd, offset, sentinel);
        require(unlink(name) == 0, "unlink final disposable segment");
        fflush(stdout);
    }
    return 0;
}
