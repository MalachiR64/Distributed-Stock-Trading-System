#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <sys/socket.h>

#define READ_BUFFER_SIZE 1024
#define ACCUM_BUFFER_SIZE 8192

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

static int parse_event_line(const char *line, int *event_id, double *price) {
    char symbol[32];
    long long ts_us;
    int volume;

    int matched = sscanf(
        line,
        "EVENT_ID=%d TS_US=%lld SYMBOL=%31s PRICE=%lf VOLUME=%d",
        event_id,
        &ts_us,
        symbol,
        price,
        &volume
    );

    return (matched == 5) ? 0 : -1;
}

int main(void) {
    const char *consumer_ip = getenv("CONSUMER_IP");
    const char *worker_port_str = getenv("WORKER_PORT");

    if (consumer_ip == NULL || worker_port_str == NULL) {
        fprintf(stderr, "Missing CONSUMER_IP or WORKER_PORT environment variable\n");
        return 1;
    }

    int worker_port = atoi(worker_port_str);
    if (worker_port <= 0 || worker_port > 65535) {
        fprintf(stderr, "Invalid WORKER_PORT: %s\n", worker_port_str);
        return 1;
    }

    int sock = socket(AF_INET6, SOCK_STREAM, 0);
    if (sock < 0) {
        perror("socket failed");
        return 1;
    }

    struct sockaddr_in6 addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin6_family = AF_INET6;
    addr.sin6_port = htons(worker_port);

    if (inet_pton(AF_INET6, consumer_ip, &addr.sin6_addr) <= 0) {
        fprintf(stderr, "Invalid IPv6 address: %s\n", consumer_ip);
        close(sock);
        return 1;
    }

    if (connect(sock, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("connect failed");
        close(sock);
        return 1;
    }

    const char *hello = "WORKER_REGISTER\n";
    if (send_all(sock, hello, strlen(hello)) < 0) {
        close(sock);
        return 1;
    }

    printf("Connected to consumer worker port at [%s]:%d\n", consumer_ip, worker_port);
    fflush(stdout);

    char read_buffer[READ_BUFFER_SIZE];
    char accum_buffer[ACCUM_BUFFER_SIZE];
    size_t accum_len = 0;

    while (1) {
        ssize_t n = read(sock, read_buffer, sizeof(read_buffer));
        if (n < 0) {
            perror("read failed");
            break;
        }

        if (n == 0) {
            printf("Consumer disconnected.\n");
            fflush(stdout);
            break;
        }

        if (accum_len + (size_t)n >= sizeof(accum_buffer)) {
            fprintf(stderr, "Input buffer overflow, clearing buffer.\n");
            accum_len = 0;
        }

        memcpy(accum_buffer + accum_len, read_buffer, (size_t)n);
        accum_len += (size_t)n;

        size_t start = 0;
        for (size_t i = 0; i < accum_len; i++) {
            if (accum_buffer[i] == '\n') {
                accum_buffer[i] = '\0';

                const char *line = accum_buffer + start;

                if (strcmp(line, "WORKER_REGISTER_ACK") == 0) {
                    // optional future use
                } else {
                    int event_id;
                    double price;

                    if (parse_event_line(line, &event_id, &price) == 0) {
                        // simulate work
                        usleep(200000);  // 200 ms

                        char reply[128];
                        int len = snprintf(
                            reply,
                            sizeof(reply),
                            "DONE EVENT_ID=%d PRICE=%.2f\n",
                            event_id,
                            price
                        );

                        if (len < 0 || len >= (int)sizeof(reply)) {
                            fprintf(stderr, "Reply formatting error\n");
                            break;
                        }

                        if (send_all(sock, reply, (size_t)len) < 0) {
                            break;
                        }

                        printf("Processed event %d, price %.2f\n", event_id, price);
                        fflush(stdout);
                    } else {
                        fprintf(stderr, "Failed to parse event line: %s\n", line);
                    }
                }

                start = i + 1;
            }
        }

        if (start > 0) {
            memmove(accum_buffer, accum_buffer + start, accum_len - start);
            accum_len -= start;
        }
    }

    close(sock);
    return 0;
}