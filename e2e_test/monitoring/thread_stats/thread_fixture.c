// Copyright 2026 RisingWave Labs
// SPDX-License-Identifier: Apache-2.0

#define _GNU_SOURCE
#include <pthread.h>
#include <stdlib.h>
#include <unistd.h>

static void *thread_stats_blocking_frame(void *name) {
    pthread_setname_np(pthread_self(), name);
    for (;;) {
        pause();
    }
    return NULL;
}

// Keep the same native stack alive in two processes with distinct thread names.
__attribute__((constructor)) static void start_fixture(void) {
    char *name = getenv("RW_TEST_THREAD_NAME");
    if (name) {
        // Do not start fixture threads in child tools launched by RisingWave.
        unsetenv("LD_PRELOAD");
        pthread_t thread;
        if (pthread_create(&thread, NULL, thread_stats_blocking_frame, name)) {
            abort();
        }
    }
}
