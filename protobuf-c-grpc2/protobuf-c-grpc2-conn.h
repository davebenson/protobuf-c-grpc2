/*
 * protobuf-c-grpc2, "sans-I/O": connections for a caller that owns the sockets
 * (and TLS) itself, as tests do. Most programs do not need this: they give a
 * server or client an I/O system and let it run its own connections (see
 * protobuf-c-grpc2.h).
 *
 *  - server: protobuf_c_grpc2_server_new(NULL) and
 *    protobuf_c_grpc2_server_add_service(), then
 *    protobuf_c_grpc2_conn_server_new() for each accepted connection;
 *  - client: protobuf_c_grpc2_conn_client_new() (its options are
 *    initialised with PROTOBUF_C_GRPC2_CONN_OPTIONS_INIT), then
 *    protobuf_c_grpc2_conn_client_service() for a ProtobufCService to use
 *    with the generated callers;
 *  - both: feed the bytes received to protobuf_c_grpc2_conn_read(), send
 *    what protobuf_c_grpc2_conn_write() gives, and call
 *    protobuf_c_grpc2_conn_handle_expiry() when
 *    protobuf_c_grpc2_conn_get_timeout_ns() says to.
 *
 * A connection, and every call made through it, must be used from one thread
 * (or with external locking).
 */
#ifndef PROTOBUF_C_GRPC2_CONN_H
#define PROTOBUF_C_GRPC2_CONN_H

#include "protobuf-c-grpc2.h"

#ifdef __cplusplus
extern "C" {
#endif

/** One HTTP/2 connection, either the client or the server end. */
typedef struct ProtobufCGrpc2Conn ProtobufCGrpc2Conn;

/** Options for a connection; see the note above about `struct_size`. */
typedef struct ProtobufCGrpc2ConnOptions {
	/** sizeof(ProtobufCGrpc2ConnOptions). */
	size_t struct_size;
	/** Largest accepted message in bytes; 0 means 4 MiB. */
	size_t max_message_size;
	/** Client only: value of the `:authority` header; default "localhost". */
	const char *authority;
	/** Client only: `:scheme` header, "http" (default) or "https". */
	const char *scheme;
	/**
	 * Client: the timeout (ms, 0 = none) that service handles start with;
	 * see protobuf_c_grpc2_client_service_set_timeout_ms().
	 * Server: the deadline (ms, 0 = none) applied to calls whose client
	 * sent no `grpc-timeout`.
	 */
	uint64_t default_timeout_ms;
	/**
	 * Server: the longest deadline (ms, 0 = unlimited) a client may ask
	 * for; longer `grpc-timeout` values are cut down to this. Calls with
	 * no deadline are not affected (use default_timeout_ms for those).
	 */
	uint64_t max_timeout_ms;
	/** Optional; see ProtobufCGrpc2CallDoneFn. */
	ProtobufCGrpc2CallDoneFn on_call_done;
	void *user_data;
	/**
	 * The flood protection of the HTTP/2 library: frames that are legal
	 * but suspect (an empty DATA frame, a PING, a WINDOW_UPDATE for a
	 * stream that has just closed, ...) each take a token from a bucket
	 * that holds `glitch_ratelim_burst` tokens and refills at
	 * `glitch_ratelim_rate` tokens per second; when it is empty the
	 * connection is closed. 0 keeps the library's default for each
	 * (10000 and 330). A busy server may need much more: a client such as
	 * gRPC C++ sends a WINDOW_UPDATE for every response it reads, and that
	 * reaches the server after the stream has closed whenever the response
	 * was quick; at tens of thousands of calls per second the default
	 * bucket runs dry in a second, and every call in flight is lost. Very
	 * large values (UINT64_MAX / 2) effectively turn the protection off.
	 */
	uint64_t glitch_ratelim_burst;
	uint64_t glitch_ratelim_rate;
	/**
	 * Keepalive: after `keepalive_time_ms` with nothing received (0: no
	 * keepalive, the default), send an HTTP/2 PING; if it is not
	 * answered within `keepalive_timeout_ms` (0: 20000), and nothing else
	 * arrives either, the connection is dead:
	 * protobuf_c_grpc2_conn_handle_expiry() fails. Pings are sent only
	 * while calls are in progress, unless `keepalive_without_calls`.
	 * Note that gRPC servers by default close a connection that pings more
	 * often than every 5 minutes without sending data, so ask before using
	 * a short time.
	 */
	uint64_t keepalive_time_ms;
	uint64_t keepalive_timeout_ms;
	bool keepalive_without_calls;
	/**
	 * Server connections: close one that has had no call for
	 * `max_connection_idle_ms`, or is `max_connection_age_ms` old (0: no
	 * limit). The client is told (GOAWAY) and calls in progress are left
	 * to finish, but for no longer than `max_connection_age_grace_ms`
	 * after the age limit (0: as long as they take).
	 */
	uint64_t max_connection_idle_ms;
	uint64_t max_connection_age_ms;
	uint64_t max_connection_age_grace_ms;
} ProtobufCGrpc2ConnOptions;

#define PROTOBUF_C_GRPC2_CONN_OPTIONS_INIT \
	{ sizeof(ProtobufCGrpc2ConnOptions) }

/** Create the server end of a connection. Returns NULL on failure. */
ProtobufCGrpc2Conn *protobuf_c_grpc2_conn_server_new(ProtobufCGrpc2Server *server,
				 const ProtobufCGrpc2ConnOptions *options);

/** Create the client end of a connection. Returns NULL on failure. */
ProtobufCGrpc2Conn *protobuf_c_grpc2_conn_client_new(const ProtobufCGrpc2ConnOptions *options);

/**
 * Free a connection. Pending client calls are completed with
 * PROTOBUF_C_ERROR_UNAVAILABLE. On the server, streams of requests not yet
 * complete are finished with an error, and streams of responses are cancelled.
 * A server handler may go on using its response closure or stream; that is
 * ignored, but the closure must still be called, and the stream finished, to
 * release the call's memory.
 * Streams of requests held by a client application stay valid (what is written
 * to them is dropped) until the application finishes them.
 */
void protobuf_c_grpc2_conn_free(ProtobufCGrpc2Conn *conn);

/**
 * Process bytes received from the peer. Application callbacks and service
 * handlers run from inside this call. Returns 0, or a negative value when
 * the connection is broken and must be closed.
 */
int protobuf_c_grpc2_conn_read(ProtobufCGrpc2Conn *conn, const uint8_t *data, size_t len);

/**
 * Produce bytes to send to the peer, at most `len` (16384 is a good size).
 * Returns the number of bytes written (0 when there is nothing to send, so
 * call it repeatedly until it returns 0) or a negative value when the
 * connection must be closed.
 */
ssize_t protobuf_c_grpc2_conn_write(ProtobufCGrpc2Conn *conn, uint8_t *buf, size_t len);

/**
 * Absolute time (CLOCK_MONOTONIC ns) at which
 * protobuf_c_grpc2_conn_handle_expiry() must next be called, or UINT64_MAX
 * for none. Covers protocol timers and the deadlines of calls.
 */
uint64_t protobuf_c_grpc2_conn_get_expiry(const ProtobufCGrpc2Conn *conn);
/**
 * Nanoseconds until protobuf_c_grpc2_conn_handle_expiry() must be called: 0 if that is
 * already due, or -1 if there is no pending timer. Use this (rather than
 * protobuf_c_grpc2_conn_get_expiry()) to arm an event loop timer, since the clock
 * behind the absolute time may differ from the loop's.
 */
int64_t protobuf_c_grpc2_conn_get_timeout_ns(const ProtobufCGrpc2Conn *conn);
/**
 * Handle expired timers, including call deadlines: a client call past its
 * deadline is cancelled (RST_STREAM CANCEL) and completes with
 * PROTOBUF_C_ERROR_DEADLINE_EXCEEDED; a server call is answered with
 * DEADLINE_EXCEEDED. (A server's handler of a unary method is not told: it can
 * keep running and its response is ignored. For streaming methods see
 * protobuf_c_grpc2_server_add_service().) Returns a negative value if the
 * connection must be closed. Must not free the connection from the
 * callbacks it triggers.
 */
int protobuf_c_grpc2_conn_handle_expiry(ProtobufCGrpc2Conn *conn);

/**
 * A ProtobufCService for `descriptor` that makes its calls on this client
 * connection. Calls behave as those of any client: see
 * protobuf_c_grpc2_client_get_service().
 *
 * The service is owned by the connection and is freed with it; calling
 * protobuf_c_service_destroy() on it is a no-op.
 */
ProtobufCService *protobuf_c_grpc2_conn_client_service(
	ProtobufCGrpc2Conn *conn,
	const ProtobufCServiceDescriptor *descriptor);

/* The next ID, and cancellation, for calls made through
 * protobuf_c_grpc2_conn_client_service(): as
 * protobuf_c_grpc2_client_next_call_id() and _client_cancel(). Each
 * connection numbers its own calls. */
int64_t protobuf_c_grpc2_conn_next_call_id(const ProtobufCGrpc2Conn *conn);
void protobuf_c_grpc2_conn_cancel(ProtobufCGrpc2Conn *conn, int64_t call_id);

#ifdef __cplusplus
}
#endif

#endif /* PROTOBUF_C_GRPC2_CONN_H */
