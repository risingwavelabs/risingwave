// Copyright 2026 RisingWave Labs
// SPDX-License-Identifier: Apache-2.0

#define _GNU_SOURCE
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/syscall.h>
#include <unistd.h>

static void *thread_stats_blocking_frame(void *name) {
    pthread_setname_np(pthread_self(), name);
    for (;;) {
        pause();
    }
    return NULL;
}

static pthread_mutex_t locks[2] = {PTHREAD_MUTEX_INITIALIZER, PTHREAD_MUTEX_INITIALIZER};
static pthread_barrier_t both_owned;
static pthread_mutex_t idle_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t idle_cond = PTHREAD_COND_INITIALIZER;

static void *invert_locks(void *first_lock) {
    int first = first_lock == &locks[0] ? 0 : 1;
    pthread_setname_np(pthread_self(), first ? "rw-lock-b" : "rw-lock-a");
    pthread_mutex_lock(&locks[first]);
    // Record ground truth in the test's private working directory before blocking.
    FILE *file = fopen(first ? "lock-b" : "lock-a", "w");
    if (!file) abort();
    fprintf(file, "%ld %p %p", syscall(SYS_gettid), first_lock, (void *)&locks[1 - first]);
    fclose(file);
    pthread_barrier_wait(&both_owned);
    pthread_mutex_lock(&locks[1 - first]);
    abort();
}

static void *wait_on_condition(void *unused) {
    pthread_setname_np(pthread_self(), "rw-cond-wait");
    pthread_mutex_lock(&idle_mutex);
    for (;;) pthread_cond_wait(&idle_cond, &idle_mutex);
    return NULL;
}

// This file is compiled without DWARF. Keep a named frame whose argument is unavailable.
__attribute__((visibility("hidden"))) void rd_kafka_destroy_app(pthread_rwlock_t *rk) {
    pthread_rwlock_wrlock(rk);
    abort();
}

void start_kafka_lock_fixture(void);

// Keep the same native stack alive in two processes with distinct thread names.
__attribute__((constructor)) static void start_fixture(void) {
    char *name = getenv("RW_TEST_THREAD_NAME");
    if (name) {
        // Do not start fixture threads in child tools launched by RisingWave.
        unsetenv("LD_PRELOAD");
        pthread_t thread;
        if (!strcmp(name, "rw-stats-target") &&
            (pthread_barrier_init(&both_owned, NULL, 2) ||
             pthread_create(&thread, NULL, invert_locks, &locks[0]) ||
             pthread_create(&thread, NULL, invert_locks, &locks[1]) ||
             pthread_create(&thread, NULL, wait_on_condition, NULL))) {
            abort();
        }
        if (!strcmp(name, "rw-stats-target")) {
            start_kafka_lock_fixture();
        }
        if (pthread_create(&thread, NULL, thread_stats_blocking_frame, name)) {
            abort();
        }
    }
}
