#pragma once
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Borrowed NUL-terminated UTF-8 JSON config including a 64-hex auth_token.
 * Returns the 127.0.0.1 port, or a negative error code. */
int32_t engine_start(const char *config);
void engine_stop(void);

#ifdef __cplusplus
}
#endif
