/*
 * io_uring adapter for protobuf-c-grpc2 (library: protobuf-c-grpc2-uring).
 *
 * A small single-threaded event loop on Linux's io_uring (through liburing),
 * for programs that have no event loop of their own. Like the poll adapter, the
 * loop is an object separate from the I/O systems that run on it, so a server
 * and a client (each of which owns an I/O system) can share one loop.
 *
 * Accepting, connecting, receiving and sending (when the socket's buffer is
 * full) are io_uring operations, submitted together once per iteration of the
 * loop, so a busy loop makes about one system call per iteration however many
 * connections it serves. Timers are kept by the loop and bound the time it
 * waits.
 *
 * The loop is single-threaded, except that the I/O system's `post` function
 * (used by thread safe clients) may be called from other threads; it wakes the
 * loop through an eventfd that the loop owns.
 *
 * Requires Linux 5.6 or later. protobuf_c_grpc2_uring_loop_new() returns NULL
 * (with `errno` set, ENOSYS or EPERM typically) where io_uring is missing or
 * forbidden (some container runtimes block it), so that a program can fall
 * back to the poll adapter.
 *
 * Limitations: host names given to `connect` are resolved with a blocking
 * getaddrinfo() call (numeric addresses never block); `listen` takes address
 * literals only, like the other adapters.
 */
#ifndef PROTOBUF_C_GRPC2_URING_H
#define PROTOBUF_C_GRPC2_URING_H

#include "protobuf-c-grpc2.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef struct ProtobufCGrpc2UringLoop ProtobufCGrpc2UringLoop;

/**
 * Options for protobuf_c_grpc2_uring_loop_new(). Like the other options
 * structs of this library, set `struct_size` to sizeof the struct (the _INIT
 * macro does) and leave the fields you do not use zeroed.
 */
typedef struct ProtobufCGrpc2UringLoopOptions {
	/** sizeof(ProtobufCGrpc2UringLoopOptions). */
	size_t struct_size;
	/** The number of entries of the submission queue (rounded up to a
	 *  power of two by the kernel); 0 means 256. Operations beyond it are
	 *  not lost: the loop submits early when the queue is full. */
	unsigned entries;
} ProtobufCGrpc2UringLoopOptions;

#define PROTOBUF_C_GRPC2_URING_LOOP_OPTIONS_INIT \
	{ sizeof(ProtobufCGrpc2UringLoopOptions) }

/**
 * Create an event loop. `options` may be NULL. Returns NULL on failure, with
 * `errno` set (see above).
 */
ProtobufCGrpc2UringLoop *
protobuf_c_grpc2_uring_loop_new(const ProtobufCGrpc2UringLoopOptions *options);

/**
 * Options for protobuf_c_grpc2_io_system_new_uring().
 *
 *   ProtobufCGrpc2UringOptions o = PROTOBUF_C_GRPC2_URING_OPTIONS_INIT;
 *   o.loop = loop;
 *   io = protobuf_c_grpc2_io_system_new_uring(&o);
 */
typedef struct ProtobufCGrpc2UringOptions {
	/** sizeof(ProtobufCGrpc2UringOptions). */
	size_t struct_size;
	/** Required: the loop to run on. */
	ProtobufCGrpc2UringLoop *loop;
	/** How many jobs of run_in_background() run at once, on threads of a
	 *  pool of this I/O system's own; 0 means 4. Further jobs wait. */
	unsigned thread_pool_size;
} ProtobufCGrpc2UringOptions;

#define PROTOBUF_C_GRPC2_URING_OPTIONS_INIT { sizeof(ProtobufCGrpc2UringOptions) }

/**
 * An I/O system that runs on `options->loop`. It is created floating: the first
 * server or client to take it claims the creation reference, and further ones
 * share it. If you use it without one, call `ref` and later `destroy`.
 * The loop must outlive it.
 */
ProtobufCGrpc2IoSystem *
protobuf_c_grpc2_io_system_new_uring(const ProtobufCGrpc2UringOptions *options);

/**
 * Run the loop until nothing is left to wait for (no active connection,
 * listener or timer) or protobuf_c_grpc2_uring_loop_stop() is called.
 */
void protobuf_c_grpc2_uring_loop_run(ProtobufCGrpc2UringLoop *loop);

/**
 * Run one iteration: dispatch whatever is due and ready, waiting at most
 * `timeout_ms` milliseconds for something to happen (0: do not wait, -1:
 * wait as long as it takes). Returns nonzero if the loop still has something
 * to wait for. Useful to drive the loop from another one.
 */
int protobuf_c_grpc2_uring_loop_run_once(ProtobufCGrpc2UringLoop *loop,
					 int timeout_ms);

/** Make a running protobuf_c_grpc2_uring_loop_run() return. */
void protobuf_c_grpc2_uring_loop_stop(ProtobufCGrpc2UringLoop *loop);

/**
 * Free the loop. Returns 0, or -1 (and does nothing) if I/O systems,
 * streams, listeners or timers created on it are still alive, as for
 * uv_loop_close().
 */
int protobuf_c_grpc2_uring_loop_close(ProtobufCGrpc2UringLoop *loop);

#ifdef __cplusplus
}
#endif

#endif /* PROTOBUF_C_GRPC2_URING_H */
