#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <time.h>
#include <errno.h>

#define DEFAULT_SYMBOL "AAPL"
#define DEFAULT_PRICE 100.0

static long long current_time_us(void) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return (long long)ts.tv_sec * 1000000LL + ts.tv_nsec / 1000LL;
}

static double get_env_double(const char *name, double default_value) {
    const char *val = getenv(name);
    if (val == NULL || *val == '\0') return default_value;

    char *endptr = NULL;
    double parsed = strtod(val, &endptr);
    if (*endptr != '\0') {
        fprintf(stderr, "Invalid %s: %s\n", name, val);
        exit(1);
    }
    return parsed;
}

static int send_all(int sock, const char *buf, size_t len) {
    size_t total = 0;
    while (total < len) {
        ssize_t sent = send(sock, buf + total, len - total, 0);
        if (sent < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        total += sent;
    }
    return 0;
}

int main() {
    const char *consumer_ip = getenv("CONSUMER_IP");
    const char *port_str = getenv("PORT");

    if (consumer_ip == NULL || port_str == NULL) {
        fprintf(stderr, "Missing CONSUMER_IP or PORT environment variable\n");
        return 1;
    }

    int port = atoi(port_str);
    if (port <= 0 || port > 65535) {
        fprintf(stderr, "Invalid PORT: %s\n", port_str);
        return 1;
    }

    const char *symbol = getenv("SYMBOL");
    if (symbol == NULL || *symbol == '\0') {
        symbol = DEFAULT_SYMBOL;
    }

    double price = get_env_double("START_PRICE", DEFAULT_PRICE);

    int sock;
    struct sockaddr_in6 serv_addr;

    sock = socket(AF_INET6, SOCK_STREAM, 0);
    if (sock < 0) {
        perror("socket failed");
        return 1;
    }

    memset(&serv_addr, 0, sizeof(serv_addr));
    serv_addr.sin6_family = AF_INET6;
    serv_addr.sin6_port = htons(port);

    if (inet_pton(AF_INET6, consumer_ip, &serv_addr.sin6_addr) <= 0) {
        fprintf(stderr, "Invalid IPv6 address: %s\n", consumer_ip);
        close(sock);
        return 1;
    }

    if (connect(sock, (struct sockaddr *)&serv_addr, sizeof(serv_addr)) < 0) {
        perror("connect failed");
        close(sock);
        return 1;
    }

    printf("Connected to consumer at [%s]:%d\n", consumer_ip, port);
    fflush(stdout);

    srand((unsigned int)time(NULL));
    int event_id = 0;


    while (1) {
        double change = ((rand() % 2001) - 1000) / 1000.0;
        price += change;
        if (price < 1.0) price = 1.0;


        int volume = rand() % 1000 + 1;
        long long ts = current_time_us();

        char message[256];
        int len = snprintf(
            message,
            sizeof(message),
            "EVENT_ID=%d TS_US=%lld SYMBOL=%s PRICE=%.2f VOLUME=%d\n",
            event_id,
            ts,
            symbol,            
            price,
            volume
        );

        if (len < 0 || len >= (int)sizeof(message)) {
            fprintf(stderr, "Formatting error\n");
            break;
        }

        if (send_all(sock, message, (size_t)len) < 0) {
            perror("send failed");
            break;
        }
        usleep(29000);

        event_id++;

    }

    close(sock);
    return 0;
}