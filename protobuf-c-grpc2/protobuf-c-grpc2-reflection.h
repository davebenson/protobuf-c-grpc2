/*
 * protobuf-c-grpc2-reflection: gRPC server reflection, and the building of
 * descriptor.proto messages (DescriptorProto, FileDescriptorProto, ...) from
 * protobuf-c's runtime descriptors.
 *
 * The messages are ordinary protobuf-c structs generated from a copy of
 * google/protobuf/descriptor.proto whose package is pbc_grpc2, so their C
 * names (PbcGrpc2__DescriptorProto, ...) do not clash with an application's
 * own. The wire format is that of google.protobuf.
 *
 * A runtime descriptor keeps less than the .proto file said, so what is built
 * is an approximation that agrees on the wire and in JSON:
 *
 *  - file names and imports are made up;
 *  - oneofs are named "oneof_<first field>";
 *  - the syntax of a type is deduced (proto2 or proto3; never editions);
 *  - custom options, comments, reserved ranges, extensions and the extension
 *    ranges are lost, and so is the declaration order of fields and values.
 *
 * Descriptors without names (optimize_for = CODE_SIZE) cannot be described:
 * the functions return NULL.
 */
#ifndef PROTOBUF_C_GRPC2_REFLECTION_H
#define PROTOBUF_C_GRPC2_REFLECTION_H

#include "protobuf-c-grpc2.h"
#include "grpc2-descriptor.pb-c.h"

#ifdef __cplusplus
extern "C" {
#endif

/*
 * Each function below returns one result, allocated with `allocator` (NULL
 * for malloc), which is freed as a whole by
 * protobuf_c_grpc2_descriptor_free(). NULL is returned if memory runs out or
 * a descriptor has no name. Nothing in a result may be freed separately; the
 * result does not refer to the descriptors it was made from.
 */

/**
 * One message type. The entry types of its map fields are its nested types;
 * other nested types are not included, since a runtime descriptor does not
 * list them (use protobuf_c_grpc2_file_descriptor_set_new() for those).
 * Whether the message is proto3 is deduced from it alone.
 */
PbcGrpc2__DescriptorProto *protobuf_c_grpc2_descriptor_proto_new(
	const ProtobufCMessageDescriptor *message,
	ProtobufCAllocator *allocator);
PbcGrpc2__EnumDescriptorProto *protobuf_c_grpc2_enum_descriptor_proto_new(
	const ProtobufCEnumDescriptor *enum_descriptor,
	ProtobufCAllocator *allocator);
PbcGrpc2__ServiceDescriptorProto *protobuf_c_grpc2_service_descriptor_proto_new(
	const ProtobufCServiceDescriptor *service,
	ProtobufCAllocator *allocator);

/** What to describe; everything these refer to is described too. */
typedef struct ProtobufCGrpc2DescriptorList {
	size_t n_messages;
	const ProtobufCMessageDescriptor *const *messages;
	size_t n_enums;
	const ProtobufCEnumDescriptor *const *enums;
	size_t n_services;
	const ProtobufCServiceDescriptor *const *services;
} ProtobufCGrpc2DescriptorList;

/**
 * A set of files that together define everything in `list` and what it refers
 * to, each after the files it imports. There is a file for each package and
 * syntax; where that would make imports circular, the types of the packages
 * involved get files of their own (types that refer to each other sharing
 * one). A type that is nested in a message that was not reached is put in an
 * empty message of that name.
 */
PbcGrpc2__FileDescriptorSet *protobuf_c_grpc2_file_descriptor_set_new(
	const ProtobufCGrpc2DescriptorList *list,
	ProtobufCAllocator *allocator);

/** Free a result of one of the functions above. NULL is allowed. */
void protobuf_c_grpc2_descriptor_free(void *result);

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
