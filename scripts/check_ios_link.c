/* Link only. Keep both symbols reachable even with dead-code stripping enabled. */
#include "download.h"

int main(int argc, char **argv) {
    int32_t result = engine_start(argc > 1 ? argv[1] : 0);
    engine_stop();
    return result < 0;
}
