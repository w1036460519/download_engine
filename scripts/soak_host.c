/* Minimal host for soak_native.py. The traffic generators live in another process. */
#include <dlfcn.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <unistd.h>
#ifdef __APPLE__
#include <libproc.h>
#include <mach/mach.h>
#include <malloc/malloc.h>
#else
#include <dirent.h>
#include <sys/stat.h>
#endif

static int snapshot(void) {
    struct rusage usage;
    if (getrusage(RUSAGE_SELF, &usage)) return -1;
    int sockets = 0, fds = 0;
    int64_t heap = -1, blocks = -1;
    int64_t rss, peak = usage.ru_maxrss, footprint = -1;
#ifdef __APPLE__
    task_vm_info_data_t vm;
    mach_msg_type_number_t count = TASK_VM_INFO_COUNT;
    if (task_info(mach_task_self(), TASK_VM_INFO, (task_info_t)&vm, &count) != KERN_SUCCESS)
        return -1;
    rss = vm.resident_size;
    footprint = vm.phys_footprint;
    /* Include all malloc zones. RSS also counts code, mapped pages and retained arenas. */
    malloc_statistics_t stats;
    malloc_zone_statistics(NULL, &stats);
    heap = stats.size_in_use;
    blocks = stats.blocks_in_use;
    struct proc_fdinfo list[4096];
    int n = proc_pidinfo(getpid(), PROC_PIDLISTFDS, 0, list, sizeof(list));
    if (n <= 0 || n >= (int)sizeof(list)) return -1;
    fds = n / sizeof(list[0]);
    for (int i = 0; i < fds; i++) sockets += list[i].proc_fdtype == PROX_FDTYPE_SOCKET;
#else
    FILE *file = fopen("/proc/self/statm", "r");
    long pages;
    if (!file) return -1;
    int fields = fscanf(file, "%*d %ld", &pages);
    fclose(file);
    if (fields != 1) return -1;
    rss = (int64_t)pages * sysconf(_SC_PAGESIZE);
    peak *= 1024;
    DIR *dir = opendir("/proc/self/fd");
    if (!dir) return -1;
    struct dirent *entry;
    while ((entry = readdir(dir))) {
        if (entry->d_name[0] == '.') continue;
        int fd = atoi(entry->d_name);
        if (fd == dirfd(dir)) continue;
        struct stat info;
        if (fstat(fd, &info)) continue;
        sockets += S_ISSOCK(info.st_mode);
        fds++;
    }
    closedir(dir);
#endif
    int64_t cpu = (int64_t)(usage.ru_utime.tv_sec + usage.ru_stime.tv_sec) * 1000
                + (usage.ru_utime.tv_usec + usage.ru_stime.tv_usec) / 1000;
    printf("%" PRId64 " %" PRId64 " %" PRId64 " %d %d %" PRId64 " %" PRId64 " %" PRId64 "\n",
           rss, peak, footprint, fds, sockets, cpu, heap, blocks);
    return fflush(stdout);
}

int main(int argc, char **argv) {
    if (argc != 2) return 2;
    void *lib = dlopen(argv[1], RTLD_NOW | RTLD_LOCAL);
    if (!lib) {
        fprintf(stderr, "%s\n", dlerror());
        return 1;
    }
    int32_t (*start)(void) = dlsym(lib, "engine_start");
    void (*stop)(void) = dlsym(lib, "engine_stop");
    /* The controller passes a temporary config by pipe, never via argv. */
    char config[65538];
    if (!start || !stop || !fgets(config, sizeof(config), stdin)) return 1;
    int32_t (*get_port)(void) = dlsym(lib, "engine_get_port");
    if (!get_port || start() != 0) return 1;
    int32_t port = get_port();
    printf("%" PRId32 "\n", port);
    fflush(stdout);
    if (port <= 0) return 1;
    int command;
    while ((command = getchar()) == 'M') {
        if (snapshot()) return 1;
    }
    stop();
    return snapshot() != 0;
}
