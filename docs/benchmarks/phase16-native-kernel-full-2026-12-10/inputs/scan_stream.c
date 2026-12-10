#include <ctype.h>
#include <inttypes.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <zlib.h>

enum { WINDOW_SECONDS = 1200, LINE_SIZE = 4096 };

static char *skip_space(char *p) {
    while (isspace((unsigned char)*p)) ++p;
    return p;
}
static char *skip_token(char *p) {
    while (*p && !isspace((unsigned char)*p)) ++p;
    return skip_space(p);
}
static uint64_t ns_from_tick(uint64_t tick) {
    return tick / 3 * 125 + tick % 3 * 125 / 3;
}

int main(int argc, char **argv) {
    if (argc != 8) {
        fputs("usage: scan file.gz begin_ns focus_left_ns focus_right_ns driver_pid fixture_pid focus_path\n",stderr);
        return 2;
    }
    gzFile source = gzopen(argv[1],"rb");
    FILE *focus = fopen(argv[7],"wx");
    if (!source || !focus) return 3;
    gzbuffer(source, 1U<<20);
    static char output_buffer[256U<<10];
    setvbuf(focus,output_buffer,_IOFBF,sizeof(output_buffer));
    uint64_t origin = strtoull(argv[2],NULL,10), left = strtoull(argv[3],NULL,10),
             right = strtoull(argv[4],NULL,10), begin = UINT64_MAX, end = 0;
    uint64_t total = 0, retained = 0, marker = 0, driver = 0, fixture = 0, sched = 0,
             missing_lines = 0, max_gap = 0, gap_start = 0;
    uint64_t seconds[WINDOW_SECONDS] = {0};
    char main_proc[48], fixture_proc[48], line[LINE_SIZE];
    snprintf(main_proc,sizeof(main_proc),"(%s)",argv[5]);
    snprintf(fixture_proc,sizeof(fixture_proc),"(%s)",argv[6]);
    while (gzgets(source,line,sizeof(line))) {
        char *next, *cursor=skip_space(line);
        if (!isdigit((unsigned char)*cursor)) {
            if (strstr(line,"lost") || strstr(line,"dropped") || strstr(line,"LOST")) missing_lines++;
            continue;
        }
        uint64_t tick=strtoull(cursor,&next,10);
        cursor=skip_token(skip_space(next));
        if (!*cursor) continue;
        uint64_t now=ns_from_tick(tick);
        if (now<begin) begin=now;
        if (end && now > end && now-end > max_gap) {
            max_gap=now-end; gap_start=end;
        }
        if (now>end) end=now;
        total++;
        if (origin<=now && (now-origin)/1000000000<WINDOW_SECONDS) seconds[(now-origin)/1000000000]++;
        if (!strncmp(cursor,"MACH_",5)) sched++;
        if (!strncmp(cursor,"TRACE_LOST",10)) marker++;
        if (!strncmp(cursor,"BSC_",4) || !strncmp(cursor,"MSC_",4)) {
            driver += strstr(cursor,main_proc)!=NULL;
            fixture += strstr(cursor,fixture_proc)!=NULL;
        }
        if (left<=now && now<=right) {
            fputs(line,focus);
            retained++;
        }
    }
    int zstatus;
    gzerror(source,&zstatus);
    if (zstatus != Z_OK || gzclose(source)!=Z_OK || fclose(focus)!=0) return 4;
    unsigned populated=0;
    for (unsigned i=0;i<WINDOW_SECONDS;i++) populated+=(seconds[i]>0);
    printf("{\"first_active_ns\":%" PRIu64 ",\"last_active_ns\":%" PRIu64
           ",\"events\":%" PRIu64 ",\"scheduler_events\":%" PRIu64
           ",\"driver_syscall_rows\":%" PRIu64 ",\"fixture_syscall_rows\":%" PRIu64
           ",\"trace_lost_markers\":%" PRIu64 ",\"text_loss_candidates\":%" PRIu64
           ",\"longest_event_gap_ns\":%" PRIu64 ",\"longest_event_gap_start_ns\":%" PRIu64
           ",\"active_load_seconds_with_events\":%u,\"focus_events\":%" PRIu64 "}\n",
           begin,end,total,sched,driver,fixture,marker,missing_lines,max_gap,gap_start,populated,retained);
    return 0;
}
