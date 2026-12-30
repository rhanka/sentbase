#define _GNU_SOURCE

#include <errno.h>
#include <inttypes.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/utsname.h>
#include <time.h>
#include <unistd.h>

static int read_clock_ns(clockid_t clock_id, uint64_t *value) {
    struct timespec ts;
    if (clock_gettime(clock_id, &ts) != 0) {
        fprintf(stderr, "clock_gettime(%d): %s\n", (int)clock_id, strerror(errno));
        return -1;
    }
    if (ts.tv_sec < 0 || ts.tv_nsec < 0 || ts.tv_nsec >= 1000000000L) {
        fprintf(stderr, "clock_gettime(%d): invalid timespec\n", (int)clock_id);
        return -1;
    }
    *value = (uint64_t)ts.tv_sec * UINT64_C(1000000000) + (uint64_t)ts.tv_nsec;
    return 0;
}

static void print_json_string(const char *value) {
    putchar('"');
    for (const unsigned char *cursor = (const unsigned char *)value; *cursor != '\0'; cursor++) {
        switch (*cursor) {
            case '"': fputs("\\\"", stdout); break;
            case '\\': fputs("\\\\", stdout); break;
            case '\b': fputs("\\b", stdout); break;
            case '\f': fputs("\\f", stdout); break;
            case '\n': fputs("\\n", stdout); break;
            case '\r': fputs("\\r", stdout); break;
            case '\t': fputs("\\t", stdout); break;
            default:
                if (*cursor < 0x20) {
                    printf("\\u%04x", (unsigned int)*cursor);
                } else {
                    putchar((int)*cursor);
                }
        }
    }
    putchar('"');
}

static int read_boot_id(char *buffer, size_t capacity) {
    FILE *file = fopen("/proc/sys/kernel/random/boot_id", "re");
    if (file == NULL) {
        fprintf(stderr, "open boot_id: %s\n", strerror(errno));
        return -1;
    }
    if (fgets(buffer, (int)capacity, file) == NULL) {
        fprintf(stderr, "read boot_id: %s\n", ferror(file) ? strerror(errno) : "empty file");
        fclose(file);
        return -1;
    }
    fclose(file);
    buffer[strcspn(buffer, "\r\n")] = '\0';
    return 0;
}

static int read_namespace_link(const char *path, char *buffer, size_t capacity) {
    const ssize_t length = readlink(path, buffer, capacity - 1);
    if (length < 0 || (size_t)length >= capacity - 1) {
        fprintf(stderr, "readlink %s: %s\n", path, length < 0 ? strerror(errno) : "value too long");
        return -1;
    }
    buffer[length] = '\0';
    return 0;
}

static int sample_interval_ms(void) {
    const char *configured = getenv("H6_SAMPLE_INTERVAL_MS");
    if (configured == NULL || *configured == '\0') {
        return 1000;
    }
    char *end = NULL;
    errno = 0;
    unsigned long value = strtoul(configured, &end, 10);
    if (errno != 0 || end == configured || *end != '\0' || value < 100 || value > 60000) {
        fprintf(stderr, "H6_SAMPLE_INTERVAL_MS must be an integer from 100 to 60000\n");
        exit(2);
    }
    return (int)value;
}

int main(void) {
    const char *pod_name = getenv("POD_NAME");
    const char *node_name = getenv("NODE_NAME");
    struct utsname uts;
    char boot_id[128];
    char time_namespace[256];
    char time_for_children_namespace[256];
    if (pod_name == NULL || node_name == NULL || uname(&uts) != 0 ||
        read_boot_id(boot_id, sizeof(boot_id)) != 0 ||
        read_namespace_link("/proc/self/ns/time", time_namespace, sizeof(time_namespace)) != 0 ||
        read_namespace_link("/proc/self/ns/time_for_children", time_for_children_namespace,
                            sizeof(time_for_children_namespace)) != 0) {
        fprintf(stderr, "POD_NAME, NODE_NAME, uname, boot_id and time namespaces are required\n");
        return 2;
    }

    const int interval_ms = sample_interval_ms();
    const struct timespec delay = {
        .tv_sec = interval_ms / 1000,
        .tv_nsec = (long)(interval_ms % 1000) * 1000000L,
    };
    if (setvbuf(stdout, NULL, _IOLBF, 0) != 0) {
        fprintf(stderr, "setvbuf(stdout): %s\n", strerror(errno));
        return 1;
    }

    for (uint64_t sequence = 0;; sequence++) {
        uint64_t realtime_ns;
        uint64_t boottime_ns;
        uint64_t monotonic_ns;
        if (read_boot_id(boot_id, sizeof(boot_id)) != 0 ||
            read_namespace_link("/proc/self/ns/time", time_namespace, sizeof(time_namespace)) != 0 ||
            read_namespace_link("/proc/self/ns/time_for_children", time_for_children_namespace,
                                sizeof(time_for_children_namespace)) != 0) {
            return 1;
        }
        /* Match the product's ordering: BOOTTIME immediately before MONOTONIC. */
        if (read_clock_ns(CLOCK_REALTIME, &realtime_ns) != 0 ||
            read_clock_ns(CLOCK_BOOTTIME, &boottime_ns) != 0 ||
            read_clock_ns(CLOCK_MONOTONIC, &monotonic_ns) != 0) {
            return 1;
        }
        const uint64_t offset_ns = boottime_ns >= monotonic_ns
            ? boottime_ns - monotonic_ns
            : 0;

        fputs("{\"schema\":1,\"seq\":", stdout);
        printf("%" PRIu64, sequence);
        fputs(",\"pod\":", stdout);
        print_json_string(pod_name);
        fputs(",\"node\":", stdout);
        print_json_string(node_name);
        fputs(",\"bootId\":", stdout);
        print_json_string(boot_id);
        fputs(",\"sysname\":", stdout);
        print_json_string(uts.sysname);
        fputs(",\"machine\":", stdout);
        print_json_string(uts.machine);
        fputs(",\"timeNamespace\":", stdout);
        print_json_string(time_namespace);
        fputs(",\"timeForChildrenNamespace\":", stdout);
        print_json_string(time_for_children_namespace);
        printf(",\"realtimeNs\":\"%" PRIu64 "\"", realtime_ns);
        printf(",\"boottimeNs\":\"%" PRIu64 "\"", boottime_ns);
        printf(",\"monotonicNs\":\"%" PRIu64 "\"", monotonic_ns);
        printf(",\"offsetNs\":\"%" PRIu64 "\"}\n", offset_ns);
        if (fflush(stdout) != 0 || ferror(stdout)) {
            fprintf(stderr, "writing clock sample failed: %s\n", strerror(errno));
            return 1;
        }

        struct timespec remaining = delay;
        while (nanosleep(&remaining, &remaining) != 0) {
            if (errno != EINTR) {
                fprintf(stderr, "nanosleep: %s\n", strerror(errno));
                return 1;
            }
        }
    }
}
