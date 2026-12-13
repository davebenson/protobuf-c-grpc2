/*
 * The zstd compression plugin: "zstd" for the `compressors` and
 * `send_compression` options (see protobuf-c-grpc2-compress.h). Link
 * protobuf-c-grpc2-zstd. Not every gRPC implementation reads zstd (grpc-java
 * and grpc-go need an extra package).
 */
#ifndef PROTOBUF_C_GRPC2_ZSTD_H_
#define PROTOBUF_C_GRPC2_ZSTD_H_

#include "protobuf-c-grpc2-compress.h"

#ifdef __cplusplus
extern "C" {
#endif

/** "zstd" (a zstd frame per message). Static, shareable across threads. */
extern const ProtobufCGrpc2Compressor protobuf_c_grpc2_zstd;

#ifdef __cplusplus
}
#endif

#endif
