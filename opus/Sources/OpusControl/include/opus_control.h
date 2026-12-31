// Fixed-arity wrappers for the variadic `opus_encoder_ctl` requests Skywave
// uses. Swift cannot call C variadic functions. Each returns libopus's own
// status code (OPUS_OK on success), so callers can check it.

#ifndef SKYWAVE_OPUS_CONTROL_H
#define SKYWAVE_OPUS_CONTROL_H

#include "opus.h"

#ifdef __cplusplus
extern "C" {
#endif

int skywave_opus_encoder_set_bitrate(OpusEncoder *encoder, opus_int32 bitsPerSecond);
int skywave_opus_encoder_set_signal_voice(OpusEncoder *encoder);
int skywave_opus_encoder_set_vbr(OpusEncoder *encoder, opus_int32 enabled);
int skywave_opus_encoder_set_max_bandwidth(OpusEncoder *encoder, opus_int32 bandwidth);

#ifdef __cplusplus
}
#endif

#endif
