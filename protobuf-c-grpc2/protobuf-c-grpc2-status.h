/* Part of protobuf-c-grpc2: see LICENSE. */
#ifndef PROTOBUF_C_GRPC2_STATUS_H
#define PROTOBUF_C_GRPC2_STATUS_H

#include <stddef.h>

/** gRPC status codes. */
typedef enum {
	PROTOBUF_C_GRPC2_OK = 0,
	PROTOBUF_C_GRPC2_CANCELLED = 1,
	PROTOBUF_C_GRPC2_UNKNOWN = 2,
	PROTOBUF_C_GRPC2_INVALID_ARGUMENT = 3,
	PROTOBUF_C_GRPC2_DEADLINE_EXCEEDED = 4,
	PROTOBUF_C_GRPC2_NOT_FOUND = 5,
	PROTOBUF_C_GRPC2_ALREADY_EXISTS = 6,
	PROTOBUF_C_GRPC2_PERMISSION_DENIED = 7,
	PROTOBUF_C_GRPC2_RESOURCE_EXHAUSTED = 8,
	PROTOBUF_C_GRPC2_FAILED_PRECONDITION = 9,
	PROTOBUF_C_GRPC2_ABORTED = 10,
	PROTOBUF_C_GRPC2_OUT_OF_RANGE = 11,
	PROTOBUF_C_GRPC2_UNIMPLEMENTED = 12,
	PROTOBUF_C_GRPC2_INTERNAL = 13,
	PROTOBUF_C_GRPC2_UNAVAILABLE = 14,
	PROTOBUF_C_GRPC2_DATA_LOSS = 15,
	PROTOBUF_C_GRPC2_UNAUTHENTICATED = 16
} ProtobufCGrpc2Status;

/**
 * How a call ended, as callbacks are told. The library fills these in, and
 * may add members at the end: `struct_size` says how many it knows of.
 */
typedef struct ProtobufCGrpc2CallStatus {
	size_t struct_size;
	ProtobufCGrpc2Status code;
	const char *message;		/* may be NULL */
} ProtobufCGrpc2CallStatus;

#endif
