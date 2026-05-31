#include "consumer.h"

static double last20[WINDOW_SIZE];
static int last20_count = 0;
static int last20_pos = 0;
static double last20_sum = 0.0;

void add_processed_price(double price) {
    if (last20_count < WINDOW_SIZE) {
        last20[last20_pos] = price;
        last20_sum += price;
        last20_pos = (last20_pos + 1) % WINDOW_SIZE;
        last20_count++;
    } else {
        last20_sum -= last20[last20_pos];
        last20[last20_pos] = price;
        last20_sum += price;
        last20_pos = (last20_pos + 1) % WINDOW_SIZE;
    }
}

double avg_last20(void) {
    if (last20_count == 0) return 0.0;
    return last20_sum / last20_count;
}

int last20_is_full(void) {
    return last20_count == WINDOW_SIZE;
}

const char *compute_signal(double current_price) {
    double avg = avg_last20();

    if (current_price > avg) return "BUY";
    if (current_price < avg) return "SELL";
    return "HOLD";
}