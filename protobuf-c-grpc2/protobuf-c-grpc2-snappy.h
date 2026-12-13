/*
 * The snappy compression plugin: "snappy" for the `compressors` and
 * `send_compression` options (see protobuf-c-grpc2-compress.h). Link
 * protobuf-c-grpc2-snappy.
 *
 * Each message is one snappy block (the raw format, not the framing format
 * with stream identifiers), which is what gRPC implementations that have a
 * "snappy" encoding (grpc-java with a plugin, grpc-core's registry) use.
 * Fast and light, with a lower ratio than gzip or zstd.
 */
#ifndef PROTOBUF_C_GRPC2_SNAPPY_H_
#define PROTOBUF_C_GRPC2_SNAPPY_H_

#include "protobuf-c-grpc2-compress.h"

#ifdef __cplusplus
extern "C" {
#endif

/** "snappy". Static, shareable across threads. */
extern const ProtobufCGrpc2Compressor protobuf_c_grpc2_snappy;

#ifdef __cplusplus
}
#endif

#endif
