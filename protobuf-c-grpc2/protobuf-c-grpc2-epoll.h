/*
 * epoll(7) adapter for protobuf-c-grpc2 (library: protobuf-c-grpc2-epoll).
 * Linux.
 *
 * The same kind of loop as the poll(2) adapter (protobuf-c-grpc2-poll.h), for
 * programs that have many connections: the loop's own work does not grow with
 * their number.
 *
 * The loop is single-threaded, except that the I/O system's `post` function
 * (used by thread safe clients) may be called from other threads; it wakes the
 * loop through an eventfd that the loop owns.
 *
 * Limitations: host names given to `connect` are resolved with a blocking
 * getaddrinfo() call (numeric addresses never block); `listen` takes address
 * literals only, like the other adapters.
 */
#ifndef PROTOBUF_C_GRPC2_EPOLL_H
#define PROTOBUF_C_GRPC2_EPOLL_H

#include "protobuf-c-grpc2.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef struct ProtobufCGrpc2EpollLoop ProtobufCGrpc2EpollLoop;

/** Create an event loop. Returns NULL on failure. */
ProtobufCGrpc2EpollLoop *protobuf_c_grpc2_epoll_loop_new(void);

/**
 * Options for protobuf_c_grpc2_io_system_new_epoll(). Like the other options
 * structs of this library, set `struct_size` to sizeof the struct (the _INIT
 * macro does) and leave the fields you do not use zeroed.
 *
 *   ProtobufCGrpc2EpollOptions o = PROTOBUF_C_GRPC2_EPOLL_OPTIONS_INIT;
 *   o.loop = loop;
 *   io = protobuf_c_grpc2_io_system_new_epoll(&o);
 */
typedef struct ProtobufCGrpc2EpollOptions {
	/** sizeof(ProtobufCGrpc2EpollOptions). */
	size_t struct_size;
	/** Required: the loop to run on. */
	ProtobufCGrpc2EpollLoop *loop;
	/** How many jobs of run_in_background() run at once, on threads of a
	 *  pool of this I/O system's own; 0 means 4. Further jobs wait. */
	unsigned thread_pool_size;
} ProtobufCGrpc2EpollOptions;

#define PROTOBUF_C_GRPC2_EPOLL_OPTIONS_INIT { sizeof(ProtobufCGrpc2EpollOptions) }

/**
 * An I/O system that runs on `options->loop`. It is created floating: the first
 * server or client to take it claims the creation reference, and further ones
 * share it. If you use it without one, call `ref` and later `destroy`.
 * The loop must outlive it.
 */
ProtobufCGrpc2IoSystem *
protobuf_c_grpc2_io_system_new_epoll(const ProtobufCGrpc2EpollOptions *options);

/**
 * Run the loop until nothing is left to wait for (no active connection,
 * listener or timer) or protobuf_c_grpc2_epoll_loop_stop() is called.
 */
void protobuf_c_grpc2_epoll_loop_run(ProtobufCGrpc2EpollLoop *loop);

/**
 * Run one iteration: dispatch whatever is due and ready, waiting at most
 * `timeout_ms` milliseconds for something to happen (0: do not wait, -1:
 * wait as long as it takes). Returns nonzero if the loop still has something
 * to wait for. Useful to drive the loop from another one.
 */
int protobuf_c_grpc2_epoll_loop_run_once(ProtobufCGrpc2EpollLoop *loop,
					int timeout_ms);

/** Make a running protobuf_c_grpc2_epoll_loop_run() return. */
void protobuf_c_grpc2_epoll_loop_stop(ProtobufCGrpc2EpollLoop *loop);

/**
 * Free the loop. Returns 0, or -1 (and does nothing) if I/O systems,
 * streams, listeners or timers created on it are still alive, as for
 * uv_loop_close().
 */
int protobuf_c_grpc2_epoll_loop_close(ProtobufCGrpc2EpollLoop *loop);

#ifdef __cplusplus
}
#endif

#endif /* PROTOBUF_C_GRPC2_EPOLL_H */
