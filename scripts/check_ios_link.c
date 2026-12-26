#include "download.h"

int main(void) {
    int32_t result = engine_start();
    int32_t port = engine_get_port();
    engine_stop();
    return result < 0 || port <= 0;
}
