/*
 * A small hash table from positive int64_t IDs to pointers (private to the
 * library). Open addressing with linear probing; removal moves later entries
 * back, so there are no tombstones. A zeroed struct is an empty map.
 */
#ifndef PROTOBUF_C_GRPC2_IDMAP_H
#define PROTOBUF_C_GRPC2_IDMAP_H

#include <stddef.h>
#include <stdint.h>

typedef struct {
	int64_t id;			/* 0: the slot is empty */
	void *value;
} ProtobufCGrpc2__IdSlot;

typedef struct {
	ProtobufCGrpc2__IdSlot *slots;
	size_t n_slots;			/* 0 or a power of two */
	size_t n_used;
} ProtobufCGrpc2__IdMap;

/* Add `id` (positive, not already there) with `value` (not NULL). Returns 0,
 * or -1 if out of memory, and then the map is unchanged. */
int protobuf_c_grpc2__idmap_insert(ProtobufCGrpc2__IdMap *map, int64_t id,
				   void *value);
/* The value of `id`, or NULL. */
void *protobuf_c_grpc2__idmap_get(const ProtobufCGrpc2__IdMap *map,
				  int64_t id);
/* Remove `id`, returning its value, or NULL if it was not there. */
void *protobuf_c_grpc2__idmap_remove(ProtobufCGrpc2__IdMap *map, int64_t id);
/* Free the table (not the values); the map is then empty. */
void protobuf_c_grpc2__idmap_clear(ProtobufCGrpc2__IdMap *map);

#endif
