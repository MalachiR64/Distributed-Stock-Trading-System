#ifndef CONSUMER_H
#define CONSUMER_H

#include <stddef.h>
#include <pthread.h>

#define READ_BUFFER_SIZE 1024
#define ACCUM_BUFFER_SIZE 8192
#define MAX_WORKERS 5
#define MAX_QUEUE 1024
#define WINDOW_SIZE 20

typedef struct {
    char line[256];
    int event_id;
    double price;
} Event;

typedef struct {
    int fd;
    int busy;
    int active;
    char accum[ACCUM_BUFFER_SIZE];
    size_t accum_len;
} Worker;

typedef struct {
    int producer_fd;
} IngestArgs;

extern Worker workers[MAX_WORKERS];
extern int active_workers;
extern int starting_trade_amount;
extern pthread_mutex_t lock;

void add_processed_price(double price);
double avg_last20(void);
int last20_is_full(void);
const char *compute_signal(double current_price);

#endif