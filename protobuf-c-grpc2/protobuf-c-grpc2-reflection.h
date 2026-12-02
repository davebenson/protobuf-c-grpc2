/*
 * protobuf-c-grpc2-reflection: gRPC server reflection. The descriptors it
 * serves are built by protobuf-c-grpc2-descriptors, whose header says how
 * they differ from the .proto files.
 */
#ifndef PROTOBUF_C_GRPC2_REFLECTION_H
#define PROTOBUF_C_GRPC2_REFLECTION_H

#include "protobuf-c-grpc2.h"
#include "protobuf-c-grpc2-descriptors.h"

#ifdef __cplusplus
extern "C" {
#endif

/* ------------------------------------------------------------------ */
/* Server reflection */

typedef struct ProtobufCGrpc2Reflection ProtobufCGrpc2Reflection;

/**
 * Add the reflection service to a server, as grpc.reflection.v1 and
 * grpc.reflection.v1alpha. It describes the services that are registered
 * with the server when a reflection call makes its first request (including
 * the reflection services). An authenticator of the server applies to it as
 * to any service. Returns NULL on failure, for instance if reflection has
 * been added already.
 */
ProtobufCGrpc2Reflection *protobuf_c_grpc2_reflection_new(
	ProtobufCGrpc2Server *server);

/** Free it, after the server it was added to has been freed. */
void protobuf_c_grpc2_reflection_free(ProtobufCGrpc2Reflection *reflection);

#ifdef __cplusplus
}
#endif

#endif /* PROTOBUF_C_GRPC2_REFLECTION_H */
