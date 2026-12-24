#define _POSIX_C_SOURCE 200809L
#include "lab.h"
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

/* Implement all marked TODO regions. Provided functions and signatures are fixed. */
int queue_init(Queue *q,size_t capacity){
/* STUDENT_BEGIN queue_init */
    if (q == NULL || capacity == 0)
        return -1;

    memset(q, 0, sizeof(*q));

    q->items[0] = calloc(capacity, sizeof(Record));
    if (q->items[0] == NULL)
        return -1;

    q->items[1] = calloc(capacity, sizeof(Record));
    if (q->items[1] == NULL) {
        free(q->items[0]);
        q->items[0] = NULL;
        return -1;
    }

    if (pthread_mutex_init(&q->lock, NULL) != 0) {
        free(q->items[1]);
        free(q->items[0]);
        q->items[0] = NULL;
        q->items[1] = NULL;
        return -1;
    }

    if (pthread_cond_init(&q->not_empty, NULL) != 0) {
        pthread_mutex_destroy(&q->lock);
        free(q->items[1]);
        free(q->items[0]);
        q->items[0] = NULL;
        q->items[1] = NULL;
        return -1;
    }

    if (pthread_cond_init(&q->not_full, NULL) != 0) {
        pthread_cond_destroy(&q->not_empty);
        pthread_mutex_destroy(&q->lock);
        free(q->items[1]);
        free(q->items[0]);
        q->items[0] = NULL;
        q->items[1] = NULL;
        return -1;
    }

    q->capacity = capacity;
    return 0;
/* STUDENT_END queue_init */
}
int queue_push(Queue *q,const Record *r){
/* STUDENT_BEGIN queue_push */
    if (q == NULL || r == NULL || q->capacity == 0)
        return 0;

    pthread_mutex_lock(&q->lock);

    while (q->count == q->capacity && !q->closed)
        pthread_cond_wait(&q->not_full, &q->lock);

    if (q->closed) {
        pthread_mutex_unlock(&q->lock);
        return 0;
    }

    int lane = 0;
    if (strcmp(r->severity, "ERROR") == 0 || strcmp(r->severity, "WARN") == 0)
        lane = 1;

    size_t tail = (q->head[lane] + q->lane_count[lane]) % q->capacity;
    q->items[lane][tail] = *r;
    q->lane_count[lane]++;
    q->count++;
    q->accepted++;

    if (q->count > q->peak)
        q->peak = q->count;

    pthread_cond_signal(&q->not_empty);
    pthread_mutex_unlock(&q->lock);
    return 1;

/* STUDENT_END queue_push */
}
int queue_pop(Queue *q,Record *r){
/* STUDENT_BEGIN queue_pop */
    if (q == NULL || r == NULL || q->capacity == 0)
        return 0;

    pthread_mutex_lock(&q->lock);

    while (q->count == 0 && !q->closed)
        pthread_cond_wait(&q->not_empty, &q->lock);

    if (q->count == 0) {
        pthread_mutex_unlock(&q->lock);
        return 0;
    }

    int lane;
    if (q->lane_count[1] > 0 && q->lane_count[0] > 0) {
        if (q->high_streak < HIGH_BURST) {
            lane = 1;
            q->high_streak++;
        } else {
            lane = 0;
            q->high_streak = 0;
        }
    } else if (q->lane_count[1] > 0) {
        lane = 1;
        q->high_streak = 0;
    } else {
        lane = 0;
        q->high_streak = 0;
    }

    *r = q->items[lane][q->head[lane]];
    q->head[lane] = (q->head[lane] + 1) % q->capacity;
    q->lane_count[lane]--;
    q->count--;

    pthread_cond_signal(&q->not_full);
    pthread_mutex_unlock(&q->lock);
    return 1;
/* STUDENT_END queue_pop */
}
void queue_close(Queue *q){
/* STUDENT_BEGIN queue_close */
    if (q == NULL || q->capacity == 0)
        return;

    pthread_mutex_lock(&q->lock);
    q->closed = 1;
    pthread_cond_broadcast(&q->not_empty);
    pthread_cond_broadcast(&q->not_full);
    pthread_mutex_unlock(&q->lock);
/* STUDENT_END queue_close */
}
void queue_destroy(Queue *q){
/* STUDENT_BEGIN queue_destroy */
    if (q == NULL || q->capacity == 0)
        return;

    free(q->items[0]);
    free(q->items[1]);
    q->items[0] = NULL;
    q->items[1] = NULL;

    pthread_cond_destroy(&q->not_empty);
    pthread_cond_destroy(&q->not_full);
    pthread_mutex_destroy(&q->lock);
    q->capacity = 0;
/* STUDENT_END queue_destroy */
}
int engine_init(Engine *e,Clock clock,void *arg){
/* STUDENT_BEGIN engine_init */
    /* TODO: implement engine_init. See lab.h and README.md. */
    (void)e; (void)clock; (void)arg; return -1;
/* STUDENT_END engine_init */
}
/* Caller holds the corresponding server lock. */
static int rule_update(Rule *r,unsigned k,int64_t t){
/* STUDENT_BEGIN rule_update */
    /* TODO: implement rule_update. See lab.h and README.md. */
    (void)r; (void)k; (void)t; return 0;
/* STUDENT_END rule_update */
}
void engine_process(Engine *e,const Record *r){
/* STUDENT_BEGIN engine_process */
    /* TODO: implement engine_process. See lab.h and README.md. */
    (void)e; (void)r; (void)rule_update;
/* STUDENT_END engine_process */
}
void engine_destroy(Engine *e){
/* STUDENT_BEGIN engine_destroy */
    /* TODO: implement engine_destroy. See lab.h and README.md. */
    (void)e;
/* STUDENT_END engine_destroy */
}
/* Fixed-size events are small enough for an atomic blocking pipe write.
 * The reader must still tolerate arbitrary short reads and EINTR. */
_Static_assert(sizeof(Alert) <= PIPE_BUF, "Alert must fit in PIPE_BUF");
static int audit_read_loop(int fd) {
/* STUDENT_BEGIN audit_read_loop */
    /* TODO: implement audit_read_loop. See lab.h and README.md. */
    (void)fd; return 1;
/* STUDENT_END audit_read_loop */
}
int audit_start(Audit *a) {
/* STUDENT_BEGIN audit_start */
    /* TODO: implement audit_start. See lab.h and README.md. */
    (void)a; (void)audit_read_loop; return -1;
/* STUDENT_END audit_start */
}
int audit_send(Audit *a, const Alert *event) {
/* STUDENT_BEGIN audit_send */
    /* TODO: implement audit_send. See lab.h and README.md. */
    (void)a; (void)event; return -1;
/* STUDENT_END audit_send */
}
int audit_finish(Audit *a) {
/* STUDENT_BEGIN audit_finish */
    /* TODO: implement audit_finish. See lab.h and README.md. */
    (void)a; return -1;
/* STUDENT_END audit_finish */
}
void *worker(void *p){
/* STUDENT_BEGIN worker */
    WorkerArgs *args = p;
    if (args == NULL || args->queue == NULL)
        return NULL;

    Record r;
    while (queue_pop(args->queue, &r)) {
        if (args->engine != NULL)
            engine_process(args->engine, &r);
        if (args->delay_us > 0)
            sleep_us(args->delay_us);
    }

    return NULL;
/* STUDENT_END worker */
}
int children_spawn(Children *c,int n,int port,int records,unsigned delay,unsigned seed){
/* STUDENT_BEGIN children_spawn */
    if (c == NULL)
        return -1;

    memset(c, 0, sizeof(*c));
    if (n < 1 || n > MAX_SERVERS || port <= 0 || port > 65535 || records < 0) {
        c->failed = 1;
        return -1;
    }

    c->n = n;

    char port_s[16], id_s[16], rec_s[16], delay_s[16], seed_s[16];
    snprintf(port_s, sizeof(port_s), "%d", port);
    snprintf(rec_s, sizeof(rec_s), "%d", records);
    snprintf(delay_s, sizeof(delay_s), "%u", delay);
    snprintf(seed_s, sizeof(seed_s), "%u", seed);

    for (int i = 0; i < n; i++) {
        snprintf(id_s, sizeof(id_s), "%d", i + 1);

        pid_t pid = fork();
        if (pid < 0) {
            c->failed = 1;
            return -1;
        }

        if (pid == 0) {
            sigset_t mask;
            sigemptyset(&mask);
            sigaddset(&mask, SIGINT);
            sigaddset(&mask, SIGTERM);
            sigprocmask(SIG_UNBLOCK, &mask, NULL);

            char *argv[] = {"./bin/loggen", port_s, id_s, rec_s, delay_s, seed_s, NULL};
            execv("./bin/loggen", argv);
            _exit(127);
        }

        c->pid[i] = pid;
    }

    return 0;
/* STUDENT_END children_spawn */
}
void children_poll(Children *c){
/* STUDENT_BEGIN children_poll */
    if (c == NULL)
        return;

    for (int i = 0; i < c->n; i++) {
        if (c->pid[i] <= 0)
            continue;

        int status = 0;
        pid_t rc;
        do {
            rc = waitpid(c->pid[i], &status, WNOHANG);
        } while (rc < 0 && errno == EINTR);

        if (rc == 0)
            continue;

        if (rc < 0) {
            c->failed = 1;
            c->pid[i] = 0;
            continue;
        }

        c->pid[i] = 0;
        if (!WIFEXITED(status) || WEXITSTATUS(status) != 0)
            c->failed = 1;
    }
/* STUDENT_END children_poll */
}
void children_stop(Children *c){
/* STUDENT_BEGIN children_stop */
    if (c == NULL)
        return;

    for (int i = 0; i < c->n; i++) {
        if (c->pid[i] > 0)
            kill(c->pid[i], SIGTERM);
    }
/* STUDENT_END children_stop */
}
void children_join(Children *c){
/* STUDENT_BEGIN children_join */
    if (c == NULL)
        return;

    for (int i = 0; i < c->n; i++) {
        if (c->pid[i] <= 0)
            continue;

        int status = 0;
        pid_t rc;
        do {
            rc = waitpid(c->pid[i], &status, 0);
        } while (rc < 0 && errno == EINTR);

        c->pid[i] = 0;
        if (rc < 0 || !WIFEXITED(status) || WEXITSTATUS(status) != 0)
            c->failed = 1;
    }
/* STUDENT_END children_join */
}
/* Provided callback adapter; queue_push copies the temporary input record. */
static int on_record(void *p,const Record *r){return queue_push(p,r);}
int run_project(int n,int workers,size_t capacity,int records,unsigned delay,unsigned seed,unsigned work_us){
/* STUDENT_BEGIN run_project */
    /* TODO: implement run_project. See lab.h and README.md. */
    (void)n; (void)workers; (void)capacity; (void)records; (void)delay; (void)seed; (void)work_us; (void)on_record;
    fprintf(stderr,"TODO: implement run_project\n"); return 1;
/* STUDENT_END run_project */
}
