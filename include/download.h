#pragma once
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Start returns 0 on success. Port is positive while listening. */
int32_t engine_start(void);
int32_t engine_get_port(void);
void engine_stop(void);

#ifdef __cplusplus
}
#endif
