// Copyright 2026 RisingWave Labs
// SPDX-License-Identifier: Apache-2.0

#define _GNU_SOURCE
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/syscall.h>
#include <unistd.h>

// Model only the two fields followed by the debugger in librdkafka broker teardown.
// Local symbols prevent these fixture functions from interposing on librdkafka.
struct handle { pthread_rwlock_t rk_lock; };
struct topic { struct handle *rkt_rk; };
struct partition { struct topic *rktp_rkt; pthread_mutex_t rktp_lock; };

static struct handle handle = {PTHREAD_RWLOCK_INITIALIZER};
static struct topic topic = {&handle};
static struct partition partition = {&topic, PTHREAD_MUTEX_INITIALIZER};
static pthread_rwlock_t extra_lock = PTHREAD_RWLOCK_INITIALIZER;
static pthread_barrier_t ready;

static void record_wait(const char *name) {
    FILE *file = fopen(name, "w");
    if (!file) abort();
    fprintf(file, "%ld %p %p %p %p", syscall(SYS_gettid), (void *)&handle.rk_lock,
            (void *)&partition.rktp_lock, (void *)&partition, (void *)&extra_lock);
    fclose(file);
    pthread_barrier_wait(&ready);
}

__attribute__((noinline)) static void rd_kafka_toppar_forget_leader(struct partition *rktp) {
    pthread_rwlock_rdlock(&rktp->rktp_rkt->rkt_rk->rk_lock);
    record_wait("broker-reader");
    pthread_mutex_lock(&rktp->rktp_lock);
    abort();
}

__attribute__((noinline)) static void *rd_kafka_broker_fail(void *rkb) {
    rd_kafka_toppar_forget_leader(rkb);
    return NULL;
}

static void *metadata_writer(void *unused) {
    pthread_mutex_lock(&partition.rktp_lock);
    pthread_rwlock_wrlock(&extra_lock);
    record_wait("metadata-writer");
    pthread_rwlock_wrlock(&handle.rk_lock);
    abort();
}

void rd_kafka_destroy_app(pthread_rwlock_t *rk);

static void *application_writer(void *unused) {
    record_wait("application-writer");
    rd_kafka_destroy_app(&handle.rk_lock);
    abort();
}

static void *other_reader(void *unused) {
    record_wait("other-reader");
    pthread_rwlock_rdlock(&extra_lock);
    abort();
}

void start_kafka_lock_fixture(void) {
    pthread_t thread;
    if (pthread_barrier_init(&ready, NULL, 4) ||
        pthread_create(&thread, NULL, rd_kafka_broker_fail, &partition) ||
        pthread_create(&thread, NULL, metadata_writer, NULL) ||
        pthread_create(&thread, NULL, other_reader, NULL) ||
        pthread_create(&thread, NULL, application_writer, NULL)) {
        abort();
    }
}
