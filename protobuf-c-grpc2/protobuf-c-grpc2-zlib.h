/*
 * The zlib compression plugin: "gzip" (the usual gRPC algorithm) and
 * "deflate" (zlib format) for ProtobufCGrpc2ClientOptions::compressors and
 * ProtobufCGrpc2ServerOptions::compressors. Link protobuf-c-grpc2-zlib.
 */
#ifndef PROTOBUF_C_GRPC2_ZLIB_H_
#define PROTOBUF_C_GRPC2_ZLIB_H_

#include "protobuf-c-grpc2-compress.h"

#ifdef __cplusplus
extern "C" {
#endif

/** "gzip". Static: nothing to free, usable by any number of clients, servers
 *  and threads. */
extern const ProtobufCGrpc2Compressor protobuf_c_grpc2_zlib_gzip;

/** "deflate": the zlib format (RFC 1950), as gRPC means by that name. */
extern const ProtobufCGrpc2Compressor protobuf_c_grpc2_zlib_deflate;

#ifdef __cplusplus
}
#endif

#endif
