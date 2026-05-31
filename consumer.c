#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <sys/select.h>
#include <pthread.h>

#include "consumer.h"

Worker workers[MAX_WORKERS];
int active_workers = 1;
int starting_trade_amount = 0;
pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;

static Event queue[MAX_QUEUE];
static int q_head = 0;
static int q_tail = 0;
static int q_count = 0;

static int next_dispatch_worker = 0;

static int dropped_events = 0;
static double current_trade_amount = 0.0;
static int has_position = 0;
static double shares_held = 0.0;

static int create_listener(int port) {
    int fd = socket(AF_INET6, SOCK_STREAM, 0);
    if (fd < 0) {
        perror("socket failed");
        return -1;
    }

    int opt = 1;
    if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
        perror("setsockopt failed");
        close(fd);
        return -1;
    }

    struct sockaddr_in6 addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin6_family = AF_INET6;
    addr.sin6_addr = in6addr_any;
    addr.sin6_port = htons(port);

    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("bind failed");
        close(fd);
        return -1;
    }

    if (listen(fd, 10) < 0) {
        perror("listen failed");
        close(fd);
        return -1;
    }

    return fd;
}

static int send_all(int fd, const char *buf, size_t len) {
    size_t sent_total = 0;

    while (sent_total < len) {
        ssize_t n = send(fd, buf + sent_total, len - sent_total, 0);
        if (n < 0) {
            perror("send failed");
            return -1;
        }
        sent_total += (size_t)n;
    }

    return 0;
}

static int enqueue_event(Event e) {
    if (q_count == MAX_QUEUE) {
        return -1;
    }

    queue[q_tail] = e;
    q_tail = (q_tail + 1) % MAX_QUEUE;
    q_count++;
    return 0;
}

static int dequeue_event(Event *e) {
    if (q_count == 0) {
        return -1;
    }

    *e = queue[q_head];
    q_head = (q_head + 1) % MAX_QUEUE;
    q_count--;
    return 0;
}

static int parse_event_line(const char *line, Event *e) {
    char symbol[32];
    long long ts_us;
    int volume;

    int matched = sscanf(
        line,
        "EVENT_ID=%d TS_US=%lld SYMBOL=%31s PRICE=%lf VOLUME=%d",
        &e->event_id,
        &ts_us,
        symbol,
        &e->price,
        &volume
    );

    if (matched != 5) {
        return -1;
    }

    snprintf(e->line, sizeof(e->line), "%s\n", line);
    return 0;
}

static int find_free_active_worker(void) {
    for (int offset = 0; offset < active_workers; offset++) {
        int i = (next_dispatch_worker + offset) % active_workers;

        if (workers[i].fd >= 0 && workers[i].active && !workers[i].busy) {
            next_dispatch_worker = (i + 1) % active_workers;
            return i;
        }
    }

    return -1;
}

static void try_dispatch_queued_work(void) {
    while (q_count > 0) {
        int worker_idx = find_free_active_worker();
        if (worker_idx < 0) {
            return;
        }

        Event e;
        if (dequeue_event(&e) < 0) {
            return;
        }

        if (send_all(workers[worker_idx].fd, e.line, strlen(e.line)) < 0) {
            close(workers[worker_idx].fd);
            workers[worker_idx].fd = -1;
            workers[worker_idx].busy = 0;
            workers[worker_idx].active = 0;
            continue;
        }

        workers[worker_idx].busy = 1;
        printf("Dispatched event %d to worker %d\n", e.event_id, worker_idx);
        fflush(stdout);
    }
}

static void process_worker_line(const char *line) {
    int event_id;
    double price;

    if (sscanf(line, "DONE EVENT_ID=%d PRICE=%lf", &event_id, &price) == 2) {
        add_processed_price(price);

        if (last20_is_full()) {
            double avg = avg_last20();
            const char *signal = compute_signal(price);

            if (strcmp(signal, "BUY") == 0) {
                if (!has_position && current_trade_amount > 0.0) {
                    double cash_used = current_trade_amount;
                    shares_held = cash_used / price;
                    current_trade_amount = 0.0;
                    has_position = 1;
                
                    printf("Decision: BUY | event_id=%d current=%.2f avg20=%.2f "
                           "cash_used=%.2f shares_bought=%.4f dropped=%d\n",
                           event_id, price, avg, cash_used, shares_held, dropped_events);
                    fflush(stdout);
                } else {
                    printf("Decision: BUY_SKIPPED | event_id=%d current=%.2f avg20=%.2f "
                           "cash=%.2f shares=%.4f dropped=%d\n",
                           event_id, price, avg, current_trade_amount, shares_held, dropped_events);
                    fflush(stdout);
                }
            } else if (strcmp(signal, "SELL") == 0) {
                if (has_position) {
                    current_trade_amount = shares_held * price;
                    shares_held = 0.0;
                    has_position = 0;

                    printf("Decision: SELL | event_id=%d current=%.2f avg20=%.2f "
                           "new_trade_amount=%.2f dropped=%d\n",
                           event_id, price, avg, current_trade_amount, dropped_events);
                    fflush(stdout);
                } else {
                    printf("Decision: SELL_SKIPPED | event_id=%d current=%.2f avg20=%.2f "
                           "cash=%.2f dropped=%d\n",
                           event_id, price, avg, current_trade_amount, dropped_events);
                    fflush(stdout);
                }
            } else {
                printf("Decision: HOLD | event_id=%d current=%.2f avg20=%.2f "
                       "cash=%.2f shares=%.4f dropped=%d\n",
                       event_id, price, avg, current_trade_amount, shares_held, dropped_events);
                fflush(stdout);
            }
        }
    } else {
        printf("Worker reply: %s\n", line);
        fflush(stdout);
    }
}

static void *ingest_dispatch_thread(void *arg) {
    IngestArgs *args = (IngestArgs *)arg;
    int producer_fd = args->producer_fd;

    char read_buffer[READ_BUFFER_SIZE];
    char accum_buffer[ACCUM_BUFFER_SIZE];
    size_t accum_len = 0;

    while (1) {
        ssize_t n = read(producer_fd, read_buffer, sizeof(read_buffer));
        if (n < 0) {
            perror("read producer failed");
            break;
        }

        if (n == 0) {
            printf("Producer disconnected.\n");
            fflush(stdout);
            break;
        }

        if (accum_len + (size_t)n >= sizeof(accum_buffer)) {
            fprintf(stderr, "Producer buffer overflow, clearing buffer.\n");
            accum_len = 0;
        }

        memcpy(accum_buffer + accum_len, read_buffer, (size_t)n);
        accum_len += (size_t)n;

        size_t start = 0;
        for (size_t i = 0; i < accum_len; i++) {
            if (accum_buffer[i] == '\n') {
                accum_buffer[i] = '\0';

                Event e;
                if (parse_event_line(accum_buffer + start, &e) == 0) {
                    pthread_mutex_lock(&lock);

                    if (enqueue_event(e) < 0) {
                        dropped_events++;
                        fprintf(stderr, "Event queue full, dropping event %d | total dropped=%d\n",e.event_id, dropped_events);
                    } else {
                        try_dispatch_queued_work();
                    }

                    pthread_mutex_unlock(&lock);
                } else {
                    fprintf(stderr, "Failed to parse producer line: %s\n", accum_buffer + start);
                }

                start = i + 1;
            }
        }

        if (start > 0) {
            memmove(accum_buffer, accum_buffer + start, accum_len - start);
            accum_len -= start;
        }
    }

    return NULL;
}

static void *collect_decide_thread(void *arg) {
    (void)arg;

    while (1) {
        fd_set readfds;
        FD_ZERO(&readfds);

        int max_fd = -1;

        pthread_mutex_lock(&lock);
        for (int i = 0; i < active_workers; i++) {
            if (workers[i].fd >= 0 && workers[i].active) {
                FD_SET(workers[i].fd, &readfds);
                if (workers[i].fd > max_fd) {
                    max_fd = workers[i].fd;
                }
            }
        }
        pthread_mutex_unlock(&lock);

        if (max_fd < 0) {
            usleep(100000);
            continue;
        }

        int ready = select(max_fd + 1, &readfds, NULL, NULL, NULL);
        if (ready < 0) {
            perror("select on workers failed");
            continue;
        }

        pthread_mutex_lock(&lock);

        for (int i = 0; i < active_workers; i++) {
            if (workers[i].fd >= 0 && workers[i].active && FD_ISSET(workers[i].fd, &readfds)) {
                char buf[READ_BUFFER_SIZE];
                ssize_t n = read(workers[i].fd, buf, sizeof(buf));

                if (n < 0) {
                    perror("read worker failed");
                    close(workers[i].fd);
                    workers[i].fd = -1;
                    workers[i].busy = 0;
                    workers[i].active = 0;
                    continue;
                }

                if (n == 0) {
                    printf("Worker %d disconnected.\n", i);
                    fflush(stdout);
                    close(workers[i].fd);
                    workers[i].fd = -1;
                    workers[i].busy = 0;
                    workers[i].active = 0;
                    continue;
                }

                if (workers[i].accum_len + (size_t)n >= sizeof(workers[i].accum)) {
                    fprintf(stderr, "Worker %d buffer overflow, clearing buffer.\n", i);
                    workers[i].accum_len = 0;
                }

                memcpy(workers[i].accum + workers[i].accum_len, buf, (size_t)n);
                workers[i].accum_len += (size_t)n;

                size_t start = 0;
                for (size_t j = 0; j < workers[i].accum_len; j++) {
                    if (workers[i].accum[j] == '\n') {
                        workers[i].accum[j] = '\0';
                        workers[i].busy = 0;
                        process_worker_line(workers[i].accum + start);
                        start = j + 1;
                    }
                }

                if (start > 0) {
                    memmove(
                        workers[i].accum,
                        workers[i].accum + start,
                        workers[i].accum_len - start
                    );
                    workers[i].accum_len -= start;
                }
            }
        }

        try_dispatch_queued_work();
        pthread_mutex_unlock(&lock);
    }

    return NULL;
}

int main(void) {
    const char *port_str = getenv("PORT");
    const char *worker_port_str = getenv("WORKER_PORT");
    const char *num_workers_str = getenv("NUM_WORKERS");
    const char *trade_amount_str = getenv("STARTING_TRADE_AMOUNT");
    
    
    if (port_str == NULL || worker_port_str == NULL ||
        num_workers_str == NULL || trade_amount_str == NULL) {
        fprintf(stderr, "Missing PORT, WORKER_PORT, NUM_WORKERS, or STARTING_TRADE_AMOUNT\n");
        return 1;
    }

    int producer_port = atoi(port_str);
    int worker_port = atoi(worker_port_str);
    active_workers = atoi(num_workers_str);
    starting_trade_amount = atoi(trade_amount_str);
    current_trade_amount = (double)starting_trade_amount;

    
    if (producer_port <= 0 || producer_port > 65535) {
        fprintf(stderr, "Invalid PORT: %s\n", port_str);
        return 1;
    }

    if (worker_port <= 0 || worker_port > 65535) {
        fprintf(stderr, "Invalid WORKER_PORT: %s\n", worker_port_str);
        return 1;
    }



    for (int i = 0; i < MAX_WORKERS; i++) {
        workers[i].fd = -1;
        workers[i].busy = 0;
        workers[i].active = 0;
        workers[i].accum_len = 0;
    }

    int producer_listener = create_listener(producer_port);
    if (producer_listener < 0) {
        return 1;
    }

    int worker_listener = create_listener(worker_port);
    if (worker_listener < 0) {
        close(producer_listener);
        return 1;
    }

    printf("Consumer listening for producer on port %d\n", producer_port);
    printf("Consumer listening for workers on port %d\n", worker_port);
    printf("Configured to use %d workers\n", active_workers);
    fflush(stdout);

    struct sockaddr_in6 addr;
    socklen_t addrlen = sizeof(addr);

    int producer_fd = accept(producer_listener, (struct sockaddr *)&addr, &addrlen);
    if (producer_fd < 0) {
        perror("accept producer failed");
        close(producer_listener);
        close(worker_listener);
        return 1;
    }

    printf("Producer connected.\n");
    fflush(stdout);

    int accepted = 0;
    while (accepted < MAX_WORKERS) {
        int fd = accept(worker_listener, (struct sockaddr *)&addr, &addrlen);
        if (fd < 0) {
            perror("accept worker failed");
            continue;
        }

        workers[accepted].fd = fd;
        workers[accepted].active = (accepted < active_workers) ? 1 : 0;
        workers[accepted].busy = 0;
        workers[accepted].accum_len = 0;

        printf("Worker %d connected%s\n",
               accepted,
               workers[accepted].active ? " [ACTIVE]" : " [IDLE]");
        fflush(stdout);

        accepted++;
    }

    pthread_t ingest_thread;
    pthread_t collect_thread;

    IngestArgs args;
    args.producer_fd = producer_fd;

    if (pthread_create(&ingest_thread, NULL, ingest_dispatch_thread, &args) != 0) {
        perror("pthread_create ingest failed");
        close(producer_fd);
        close(producer_listener);
        close(worker_listener);
        return 1;
    }

    if (pthread_create(&collect_thread, NULL, collect_decide_thread, NULL) != 0) {
        perror("pthread_create collect failed");
        close(producer_fd);
        close(producer_listener);
        close(worker_listener);
        return 1;
    }

    pthread_join(ingest_thread, NULL);
    pthread_join(collect_thread, NULL);

    close(producer_fd);
    close(producer_listener);
    close(worker_listener);

    for (int i = 0; i < MAX_WORKERS; i++) {
        if (workers[i].fd >= 0) {
            close(workers[i].fd);
        }
    }

    return 0;
}