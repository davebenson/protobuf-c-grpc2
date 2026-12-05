/*
 * protobuf-c-grpc2: gRPC over HTTP/2 for protobuf-c, built on nghttp2-v2.
 *
 * Servers and clients are both described using the standard ProtobufCService
 * interface; streaming methods use ProtobufCPushStream (see
 * protobuf-c-streams.h). Most programs give a server or client an I/O system and
 * let it run its own connections (see README.md).
 *
 * Underneath, the protocol is "sans-I/O", and the protobuf_c_grpc2_conn_*()
 * functions give it to a caller that owns the sockets (and TLS) itself, as
 * tests do:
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
 * Nothing in this library is thread safe unless it says so: a connection, and
 * every call made through it, must be used from one thread (or with external
 * locking). The exceptions are a client created with `thread_safe` (see
 * ProtobufCGrpc2ClientOptions), which can be called from any thread, and a
 * server created with `thread_safe` (see ProtobufCGrpc2ServerOptions), whose
 * handlers can answer from any thread.
 */
#ifndef PROTOBUF_C_GRPC2_H
#define PROTOBUF_C_GRPC2_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <sys/types.h>

#include <protobuf-c/protobuf-c.h>
#include <protobuf-c/protobuf-c-streams.h>

#include "protobuf-c-grpc2-io.h"
#include "protobuf-c-grpc2-stats.h"
#include "protobuf-c-grpc2-auth.h"

#ifdef __cplusplus
extern "C" {
#endif

/**
 * How a call ended, as callbacks are told; the codes are gRPC's
 * (ProtobufCErrorCode). The library fills these in, and may add members at the
 * end: `struct_size` says how many it knows of.
 */
typedef struct ProtobufCGrpc2CallStatus {
	size_t struct_size;
	ProtobufCErrorCode code;
	const char *message;		/* may be NULL */
} ProtobufCGrpc2CallStatus;

/** Upper-case name of a status code, e.g. "NOT_FOUND". */
const char *protobuf_c_grpc2_status_name(ProtobufCErrorCode status);

/** A set of services that connections can serve. */
typedef struct ProtobufCGrpc2Server ProtobufCGrpc2Server;
/** One HTTP/2 connection, either the client or the server end. */
typedef struct ProtobufCGrpc2Conn ProtobufCGrpc2Conn;

/**
 * Called when a call finishes, on the client and the server alike.
 * `status` is only valid during the callback. `method` is NULL on the server when the request
 * named no known method (or was not gRPC).
 */
typedef void (*ProtobufCGrpc2CallDoneFn)(const ProtobufCMethodDescriptor *method,
					 const ProtobufCGrpc2CallStatus *status,
					 void *user_data);

/*
 * About all the options structs in this library: set `struct_size` to
 * sizeof the struct (the *_INIT macros do this) and leave every other field
 * you do not use zeroed. The library reads only as many bytes as
 * `struct_size` says, so a program built against an older version of a
 * struct keeps working when fields are added at its end. A struct with
 * `struct_size` 0 is rejected.
 */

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

/*
 * The server type serves two uses. Without I/O components (options NULL,
 * or no `io`) it is just a registry of services that you attach to
 * connections you drive yourself. With an I/O system (see
 * ProtobufCGrpc2ServerOptions below) it also listens and runs its own
 * connections.
 */
typedef struct ProtobufCGrpc2ServerOptions ProtobufCGrpc2ServerOptions;

/**
 * Create a server from `options` (which may be NULL for an empty registry
 * with default settings). Services are not owned by the server; they must
 * outlive it. Returns NULL on failure, and then nothing has been taken. On
 * success the server takes its own references to `io` and `secure_transport`
 * (see ProtobufCGrpc2IoSystem::ref).
 */
ProtobufCGrpc2Server *protobuf_c_grpc2_server_new(
	const ProtobufCGrpc2ServerOptions *options);
void protobuf_c_grpc2_server_free(ProtobufCGrpc2Server *server);

/**
 * Register a service, which is looked up by its descriptor's full name.
 *
 * What a handler is given:
 *  - a stream of requests is finished with end() only if the client sent all
 *    it meant to, and otherwise with error(): for a call that was reset, timed
 *    out or lost its connection. If the handler answers first, the stream is
 *    finished when the client stops (or when the connection goes).
 *  - for a stream of responses, if the call is over before the handler
 *    finishes the stream, its cancel() is called, once, if it set one. The
 *    handler must still finish the stream. Messages written meanwhile are
 *    dropped.
 *
 * Sending is flow controlled for a producer that sets pause() on the stream:
 * it is called (true) once 64 KiB wait to be sent, and (false) when no more
 * than 32 KiB do, or when the call is over, after any cancel(). Nothing is
 * refused or lost if it writes on regardless. As protobuf-c-streams.h says,
 * do not write from inside pause(): have the loop do it (a timer, or the I/O
 * system's post()). Both are called on the loop thread, so a producer on
 * another thread should only set a flag or signal from them, and what it has
 * written that the loop has not yet taken is not counted.
 * Returns 0, or -1 if the descriptor has no name (CODE_SIZE) or the name is
 * already registered.
 */
int protobuf_c_grpc2_server_add_service(ProtobufCGrpc2Server *server, ProtobufCService *service);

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
 * Set the timeout for calls made through this client service handle from now
 * on (0 = no deadline). The deadline runs from the moment the call is
 * started and covers the whole call, streaming included; it is also sent to
 * the server as `grpc-timeout`. Handles are cheap and independent, so for
 * different timeouts, get one handle per timeout from
 * protobuf_c_grpc2_client_get_service() (or
 * protobuf_c_grpc2_conn_client_service()). Returns -1 if `service` is not a
 * client service of this library.
 */
int protobuf_c_grpc2_client_service_set_timeout_ms(ProtobufCService *service,
						   uint64_t timeout_ms);

/**
 * Get a client-side ProtobufCService for the given service descriptor. Use
 * it with the generated caller functions, or with its `invoke` directly.
 *
 * A stream of responses also gets a pause(), which makes the server wait
 * once what the HTTP/2 window allows has arrived.
 *
 * Every call has exactly one outcome. For a method with one response, the
 * closure gets the response, once the server has reported OK, or else an
 * error. A stream of responses is finished with end() after OK, or else with
 * error(). Its cancel() (set by this library) cancels the call.
 *
 * For a stream of requests: writing to it queues the message; end()
 * half-closes the call;
 * error() cancels it, and the call ends with that error's code and message
 * (the server is only told that it was cancelled). The stream must be finished
 * even if the outcome has arrived. If the call finishes first, the stream's cancel(), if the caller
 * set one before the call, is called to say that no more is wanted; what is
 * written after that is dropped.
 *
 * Set pause() on a stream of requests, before the call, to be told when to
 * stop writing: see protobuf_c_grpc2_server_add_service(), whose rules for a
 * stream of responses apply to it too.
 *
 * The service is owned by the connection and is freed with it; calling
 * protobuf_c_service_destroy() on it is a no-op.
 */
ProtobufCService *protobuf_c_grpc2_conn_client_service(
	ProtobufCGrpc2Conn *conn,
	const ProtobufCServiceDescriptor *descriptor);

/* ------------------------------------------------------------------ */
/* Servers and clients that run their own connections */

/**
 * Options for protobuf_c_grpc2_server_new(). Everything is optional except
 * `struct_size` (see the note about options structs above), but a server
 * that listens needs `io`.
 *
 *   ProtobufCGrpc2ServerOptions o = PROTOBUF_C_GRPC2_SERVER_OPTIONS_INIT;
 *   ProtobufCService *services[] = { &my_service.base };
 *   o.services = services;
 *   o.n_services = 1;
 *   o.io = protobuf_c_grpc2_io_system_new_uv(&uv_options);    // -uv library
 *   o.secure_transport = protobuf_c_grpc2_secure_transport_system_new_openssl(&ssl_options);
 *   ProtobufCGrpc2Server *server = protobuf_c_grpc2_server_new(&o);
 *   protobuf_c_grpc2_server_listen(server, "0.0.0.0", 50051);
 */
struct ProtobufCGrpc2ServerOptions {
	/** sizeof(ProtobufCGrpc2ServerOptions). */
	size_t struct_size;
	/** The services to serve, looked up by full name; the array is copied
	 *  but the services are not and must outlive the server. */
	ProtobufCService *const *services;
	size_t n_services;
	/**
	 * The event loop (see protobuf-c-grpc2-io.h). Ownership passes to the
	 * server on success, which calls its `destroy` at the end. Without it
	 * the server cannot listen.
	 */
	ProtobufCGrpc2IoSystem *io;
	/**
	 * Optional TLS. With it, connections use TLS and must negotiate ALPN
	 * "h2"; without it they are cleartext HTTP/2 (h2c), which is right
	 * behind a TLS-terminating proxy. Ownership as for `io`.
	 */
	ProtobufCGrpc2SecureTransportSystem *secure_transport;
	/** Largest accepted message in bytes; 0 means 4 MiB. */
	size_t max_message_size;
	/** Deadline (ms) for calls whose client sent no `grpc-timeout`; 0 =
	 *  none. */
	uint64_t default_timeout_ms;
	/** The longest deadline (ms) a client may ask for; 0 = unlimited. */
	uint64_t max_timeout_ms;
	/** Optional; see ProtobufCGrpc2CallDoneFn. */
	ProtobufCGrpc2CallDoneFn on_call_done;
	void *user_data;
	/**
	 * Nonzero: a service handler may call its response closure from any
	 * thread, so it can hand a request to a thread pool and answer from
	 * there. The thread that creates the server is taken to be the loop
	 * thread. A response given from another thread is packed (the message
	 * is copied, and may be freed when the closure returns) and posted to
	 * the loop with the I/O system's `post` function (so `io` is required,
	 * and must have one); the loop then sends it. Everything else stays
	 * on the loop thread: the handlers themselves are invoked there, and so
	 * are the `send` of the input stream a handler returns, `on_call_done`
	 * and protobuf_c_grpc2_server_new(), _listen() and _free().
	 *
	 * The usual rule for closures holds, and is what releases the call: the
	 * final call (the NULL message, or the one response of a method without
	 * a response stream) must be made exactly once, after which the closure
	 * is not used again. Calls to one closure must not overlap.
	 */
	bool thread_safe;
	/**
	 * Optional authenticator (see protobuf-c-grpc2-auth.h): every call to a
	 * known method is checked before its handler runs, and refused with
	 * the status it gives. Ownership as for `io`. Works without an I/O
	 * system too, for connections you drive yourself.
	 */
	ProtobufCGrpc2ServerAuth *auth;
	/**
	 * Optional: what counts the server's calls and connections (see
	 * protobuf-c-grpc2-stats.h). NULL means
	 * protobuf_c_grpc2_stats_factory_default(). The factory is only used
	 * by protobuf_c_grpc2_server_new() and stays yours.
	 */
	ProtobufCGrpc2StatsUpdaterFactory *stats_factory;
	/** The flood protection of every connection; see the same fields of
	 *  ProtobufCGrpc2ConnOptions. 0 means the library's default. */
	uint64_t glitch_ratelim_burst;
	uint64_t glitch_ratelim_rate;
	/**
	 * Serve gRPC server reflection, as grpc.reflection.v1 and
	 * grpc.reflection.v1alpha, so that tools such as grpcurl can call the
	 * server without its .proto files. It describes the services that are
	 * registered with the server when a reflection call makes its first
	 * request (including the reflection services). `auth` applies to it
	 * as to any service. protobuf_c_grpc2_server_new() fails if
	 * `services` has one of the name of the v1 service; one of the name
	 * of the v1alpha service is served instead of the library's.
	 *
	 * The descriptors are rebuilt from the generated code, so they are
	 * not those of the .proto files in every detail: see
	 * protobuf-c-grpc2-descriptors.h. grpc2-reflection.pb-c.h has the
	 * messages, for clients of the service.
	 */
	bool reflection;
	/** Keepalive and connection limits; see the same fields of
	 *  ProtobufCGrpc2ConnOptions. */
	uint64_t keepalive_time_ms;
	uint64_t keepalive_timeout_ms;
	bool keepalive_without_calls;
	uint64_t max_connection_idle_ms;
	uint64_t max_connection_age_ms;
	uint64_t max_connection_age_grace_ms;
};

#define PROTOBUF_C_GRPC2_SERVER_OPTIONS_INIT \
	{ sizeof(ProtobufCGrpc2ServerOptions) }

/** Start accepting connections; the server must have an I/O system. May be
 *  called more than once. Returns 0, or -1. */
int protobuf_c_grpc2_server_listen(ProtobufCGrpc2Server *server,
				   const char *host, unsigned port);

/*
 * protobuf_c_grpc2_server_free() on a server with an I/O system closes the
 * listeners and connections; the memory goes once the event loop has
 * finished closing them.
 */

/*
 * A client is a "channel" to one server (host and port). It connects lazily
 * on the first call and queues calls until the connection is ready. If the
 * connection is lost, calls in flight fail with UNAVAILABLE and the next
 * call reconnects. If a connection attempt fails (or the connection is
 * lost before the server ever answered, e.g. a failed TLS handshake), the
 * client backs off: calls made during the backoff fail at once with
 * UNAVAILABLE, and the delay grows exponentially up to a maximum. There is
 * one connection per client.
 */
typedef struct ProtobufCGrpc2Client ProtobufCGrpc2Client;

/**
 * Options for protobuf_c_grpc2_client_new(); `struct_size`, `host`, `port`
 * and `io` are required.
 *
 *   ProtobufCGrpc2ClientOptions o = PROTOBUF_C_GRPC2_CLIENT_OPTIONS_INIT;
 *   o.host = "example.com";
 *   o.port = 50051;
 *   o.io = protobuf_c_grpc2_io_system_new_uv(&uv_options);
 *   o.secure_transport = protobuf_c_grpc2_secure_transport_system_new_openssl(&ssl_options);
 *   ProtobufCGrpc2Client *client = protobuf_c_grpc2_client_new(&o);
 *   ProtobufCService *svc = protobuf_c_grpc2_client_get_service(client, &desc);
 */
typedef struct ProtobufCGrpc2ClientOptions {
	/** sizeof(ProtobufCGrpc2ClientOptions). */
	size_t struct_size;
	/** The server to talk to; `host` may be a name (copied). */
	const char *host;
	unsigned port;
	/** The name used for TLS (SNI and certificate verification); default:
	 *  `host`. */
	const char *server_name;
	/** Value of the `:authority` header; default "host:port". */
	const char *authority;
	/** The event loop; ownership passes to the client on success. */
	ProtobufCGrpc2IoSystem *io;
	/** Optional TLS (the server must negotiate ALPN "h2"); ownership as
	 *  for `io`. Configure trust roots and verification on the TLS
	 *  library's context. */
	ProtobufCGrpc2SecureTransportSystem *secure_transport;
	/** Largest accepted message in bytes; 0 means 4 MiB. */
	size_t max_message_size;
	/** Timeout (ms, 0 = none) that service handles start with; see
	 *  protobuf_c_grpc2_client_service_set_timeout_ms(). */
	uint64_t default_timeout_ms;
	/** Reconnection backoff: first delay and maximum, in ms (0 = 1000 and
	 *  120000), growing by x1.6. */
	uint64_t initial_backoff_ms;
	uint64_t max_backoff_ms;
	/** How long a connection attempt may take, in ms (0 = 20000). */
	uint64_t connect_timeout_ms;
	/** Optional; see ProtobufCGrpc2CallDoneFn. */
	ProtobufCGrpc2CallDoneFn on_call_done;
	void *user_data;
	/**
	 * Nonzero: service handles of this client may be invoked from any
	 * thread (and their input streams used from any thread). The thread
	 * that creates the client is taken to be the one that runs the event
	 * loop. A call made from another thread is packed, queued with the
	 * I/O system's `post` function (so `io` must have one) and started by
	 * the loop; the message is copied, so the caller keeps ownership of
	 * it. Everything the client reports, namely `closure`s, `on_call_done`
	 * and the messages of streaming calls, is delivered on the loop thread.
	 * Calls made from the loop thread are not queued.
	 *
	 * Calls from other threads cannot report a failure to start through
	 * the return value (an input stream is returned at once, and what
	 * is sent on it is queued): failures arrive as for any call, through
	 * the closure. Not thread safe, and to be done on the loop thread:
	 * protobuf_c_grpc2_client_new(), _get_service(), _free() and
	 * protobuf_c_grpc2_client_service_set_timeout_ms(). Stop all other
	 * threads before freeing the client.
	 */
	bool thread_safe;
	/**
	 * Optional call credentials (see protobuf-c-grpc2-auth.h): asked for
	 * the headers of every call, which waits for the answer before it is
	 * sent. Ownership as for `io`. Credentials are only attached to
	 * connections that use TLS: protobuf_c_grpc2_client_new() fails if
	 * they are given without `secure_transport`, unless
	 * `allow_insecure_credentials` is set (for a TLS-terminating proxy on
	 * localhost, say).
	 */
	ProtobufCGrpc2CallCredentials *credentials;
	bool allow_insecure_credentials;
	/** As for the server's: NULL means the default factory. */
	ProtobufCGrpc2StatsUpdaterFactory *stats_factory;
	/** Keepalive; see the same fields of ProtobufCGrpc2ConnOptions. It
	 *  starts once the connection is made (see `connect_timeout_ms`
	 *  for before that). */
	uint64_t keepalive_time_ms;
	uint64_t keepalive_timeout_ms;
	bool keepalive_without_calls;
	/**
	 * For protobuf_c_grpc2_sync_call_streaming_output() and
	 * _call_streaming(): how many responses of one call may wait to be
	 * read (0: 16). When that many do, the server is made to wait (the
	 * call's HTTP/2 stream gets no more window). Not a hard limit: what
	 * the window already allowed, up to 64 KiB, still arrives.
	 */
	size_t max_pending_streaming_responses;
} ProtobufCGrpc2ClientOptions;

#define PROTOBUF_C_GRPC2_CLIENT_OPTIONS_INIT \
	{ sizeof(ProtobufCGrpc2ClientOptions) }

/**
 * Create a client; no connection is made until the first call. Returns NULL
 * on failure, and then nothing has been taken. On success the client takes
 * its own references to `io` and `secure_transport`.
 */
ProtobufCGrpc2Client *protobuf_c_grpc2_client_new(
	const ProtobufCGrpc2ClientOptions *options);

/**
 * A ProtobufCService for `descriptor` that talks to the server through this
 * client. The handle stays valid across reconnects and is owned by the
 * client (do not free it). Use protobuf_c_grpc2_client_service_set_timeout_ms()
 * on it for deadlines. When a call cannot be started, the closure is called
 * with NULL and (for input streaming) the stream is NULL.
 */
ProtobufCService *protobuf_c_grpc2_client_get_service(
	ProtobufCGrpc2Client *client,
	const ProtobufCServiceDescriptor *descriptor);

/**
 * Close the connection and free the client. Calls in flight complete with
 * UNAVAILABLE, which may be reported after this returns, while the event
 * loop finishes closing the connection; the service handles become invalid
 * immediately.
 */
void protobuf_c_grpc2_client_free(ProtobufCGrpc2Client *client);

/* ------------------------------------------------------------------ */
/* Per-call settings and status */

/** The final status of one call; `status` is only valid during it. */
typedef void (*ProtobufCGrpc2StatusFn)(const ProtobufCGrpc2CallStatus *status,
				       void *data);

/**
 * What a program is told of a call it is making. The library fills it in, and
 * may add members at the end: `struct_size` says how many it knows of.
 */
typedef struct ProtobufCGrpc2BeginCallInfo {
	size_t struct_size;
	/** Positive, and not used again by the same client (0: no call). */
	int64_t call_id;
	/** The call as its call credentials will be told of it (never NULL):
	 *  its service and method. (`peer` is only filled in on servers.) */
	const ProtobufCGrpc2AuthCallInfo *auth;
} ProtobufCGrpc2BeginCallInfo;

/** See ProtobufCGrpc2ClientCaller; `info` is only valid during the call. */
typedef void (*ProtobufCGrpc2BeginCallFn)(
	const ProtobufCGrpc2BeginCallInfo *info, void *data);

/**
 * The ID that the next call made through the client will have, so that a
 * program with one thread need not set `begin_call` to learn it:
 *
 *   int64_t id = protobuf_c_grpc2_client_next_call_id(client);
 *   example__greeter__say_hello(svc, &req, on_reply, data);
 *   ... protobuf_c_grpc2_client_cancel(client, id);
 *
 * Every call takes an ID, those that fail at once included. Not for a
 * `thread_safe` client, where another thread could take it first: this
 * returns 0 (which cancels nothing), as it does for NULL.
 */
int64_t protobuf_c_grpc2_client_next_call_id(
	const ProtobufCGrpc2Client *client);

/** The same, for the calls of a connection of your own. */
int64_t protobuf_c_grpc2_conn_next_call_id(const ProtobufCGrpc2Conn *conn);

/**
 * Cancel a call of a client: it ends with CANCELLED. No further responses are
 * delivered; the last closure call (if one is due) and the caller's `status`
 * come from the event loop, never from inside this function. Does nothing if
 * the call is already over or cancelled, so an ID may be kept, and used, for
 * as long as the client lasts.
 *
 * On the loop thread, or, for a `thread_safe` client, on any thread. From
 * another thread the cancellation is passed to the loop: unless the call had
 * not been taken up yet, it may finish normally first. (If there is no memory
 * to pass it on, it is lost.)
 */
void protobuf_c_grpc2_client_cancel(ProtobufCGrpc2Client *client,
				    int64_t call_id);

/** The same, for a call made on a connection of your own
 *  (protobuf_c_grpc2_conn_client_service()); each numbers its calls. */
void protobuf_c_grpc2_conn_cancel(ProtobufCGrpc2Conn *conn, int64_t call_id);

/**
 * A service handle with settings of its own, which the program allocates
 * (on the stack, say) and need not clear. Initialise it from a handle of
 * protobuf_c_grpc2_client_get_service() (or _conn_client_service()), set the
 * fields, and call through `service` with the generated callers:
 *
 *   ProtobufCGrpc2ClientCaller caller;
 *   protobuf_c_grpc2_client_caller_init(&caller, handle);
 *   caller.status = on_status;
 *   caller.data = state;
 *   example__greeter__say_hello(&caller.service, &req, on_reply, state);
 *
 * A call takes what it needs from the caller as it is made, so the caller may
 * go away (or be changed) while the call is in flight. Several threads may use
 * one caller (of a `thread_safe` client) as long as none changes it.
 */
typedef struct ProtobufCGrpc2ClientCaller {
	ProtobufCService service;	/* call through this */
	size_t struct_size;
	/** Timeout (ms, 0 = none); starts as that of the handle. */
	uint64_t timeout_ms;
	/**
	 * Optional. Called once for every call made through this caller,
	 * before any other callback of that call (calls that fail at once
	 * included), with its ID (in `info`), for
	 * protobuf_c_grpc2_client_cancel(). It
	 * runs on the thread making the call, before the function that makes
	 * it returns, and may itself cancel the call.
	 */
	ProtobufCGrpc2BeginCallFn begin_call;
	/**
	 * Optional. Called exactly once for every call made through this
	 * caller, after the last invocation of its response closure, calls
	 * that could not be started included. It runs where the closure does.
	 */
	ProtobufCGrpc2StatusFn status;
	void *data;			/* passed to the callbacks */
	ProtobufCService *handle;	/* private */
} ProtobufCGrpc2ClientCaller;

/**
 * Returns -1, leaving `caller` unusable, if `handle` is not a client's service
 * handle. The handle must outlive the caller's use.
 */
#define protobuf_c_grpc2_client_caller_init(caller, handle) \
	protobuf_c_grpc2_client_caller_init_sized((caller), sizeof *(caller), \
						  (handle))
int protobuf_c_grpc2_client_caller_init_sized(
	ProtobufCGrpc2ClientCaller *caller, size_t struct_size,
	ProtobufCService *handle);

/* ------------------------------------------------------------------ */
/* Calls that wait */

/*
 * The protobuf_c_grpc2_sync_*() calls wait for their answers. They take a
 * client's service handle, or the `service` of a ProtobufCGrpc2ClientCaller
 * (whose timeout applies, and whose status callback is called, before the call
 * returns), of either of two sorts of client:
 *
 *  - a ProtobufCGrpc2SyncClient, which has no loop thread: threads that are
 *    waiting take turns running its loop. So nothing at all happens while no
 *    thread is in one of these calls: pings go unanswered, and a lost
 *    connection goes unnoticed until the next call.
 *  - a `thread_safe` client whose loop runs on another thread, which the
 *    waiting thread leaves to it. On the loop thread itself, where waiting
 *    would deadlock, the calls fail with FAILED_PRECONDITION; so they do for
 *    a client that is not `thread_safe`.
 *
 * Callbacks that run with the loop (on_call_done, a caller's status) run on
 * whichever thread is running it, and must not make one of these calls.
 */

/** A client for programs that only make calls that wait. */
typedef struct ProtobufCGrpc2SyncClient ProtobufCGrpc2SyncClient;

/**
 * `options` are those of protobuf_c_grpc2_client_new() (`thread_safe` is
 * implied). Its I/O system must have `run_once`, `post` and `ref` (the poll and
 * epoll adapters do), and nothing else may run that system's loop. Returns
 * NULL on failure.
 */
ProtobufCGrpc2SyncClient *protobuf_c_grpc2_sync_client_new(
	const ProtobufCGrpc2ClientOptions *options);

/** A service handle, as protobuf_c_grpc2_client_get_service(). It is for the
 *  protobuf_c_grpc2_sync_*() calls, from any thread. */
ProtobufCService *protobuf_c_grpc2_sync_client_get_service(
	ProtobufCGrpc2SyncClient *client,
	const ProtobufCServiceDescriptor *descriptor);

/** Free the client, closing its connection. No other thread may be in a call
 *  of this client, or start one, from the moment this is called. */
void protobuf_c_grpc2_sync_client_free(ProtobufCGrpc2SyncClient *client);

/** The outcome of a call with one response. */
typedef struct ProtobufCGrpc2SyncCallResult {
	/** `code` is PROTOBUF_C_ERROR_OK if the call succeeded. */
	ProtobufCError error;
	ProtobufCMessage *response;	/* NULL unless it succeeded */
} ProtobufCGrpc2SyncCallResult;

/** Free the message of the error and the response; the result may be cleared
 *  again. */
void protobuf_c_grpc2_sync_call_result_clear(
	ProtobufCGrpc2SyncCallResult *result);

/**
 * Make a unary call and wait for it. A method of another kind, an index out of
 * range or a request of the wrong type gives INVALID_ARGUMENT.
 *
 * Free the result with protobuf_c_grpc2_sync_call_result_clear(). The
 * response is a single allocation (protobuf_c_message_copy_contiguous()), so
 * do not free parts of it or pass it to protobuf_c_message_free_unpacked().
 *
 * With a loop on another thread, that loop must be kept running while any
 * thread waits: it is the loop that enforces timeouts.
 */
ProtobufCGrpc2SyncCallResult protobuf_c_grpc2_sync_call(
	ProtobufCService *service, unsigned method_index,
	const ProtobufCMessage *input);

/**
 * Call a server-streaming method and read the responses from the stream
 * returned: protobuf_c_pull_stream_get_message() waits, and so never says
 * BLOCKED. PROTOBUF_C_PULL_END means that the call succeeded; a failure of any
 * kind, one to start the call included, is PROTOBUF_C_PULL_ERROR. Release
 * messages with protobuf_c_pull_stream_free_message() (each is one
 * allocation).
 *
 * protobuf_c_pull_stream_close() the stream when done with it: before END or
 * ERROR, that cancels the call. Close it before freeing its client. Use one
 * stream from one thread at a time.
 *
 * NULL is returned only if there is no memory.
 */
ProtobufCPullStream *protobuf_c_grpc2_sync_call_streaming_output(
	ProtobufCService *service, unsigned method_index,
	const ProtobufCMessage *input);

/*
 * Streams of requests
 *
 * The two calls below take the requests from a pull stream of yours, which the
 * library reads, only on your threads, and closes, exactly once, whatever
 * becomes of the call (also if the call is refused). It sets the stream's
 * `ready`, which, unlike the rest of a stream, may be called from any thread:
 * call it only after get_message() has said BLOCKED, and, from another thread,
 * never at the same time as `producer_destroy` or after it (hold a lock of your
 * own around both).
 *
 * The next request is taken only when there is room to send it. The call is
 * half-closed only on END. On ERROR it is cancelled, so that the server cannot
 * take a part for the whole, and the call ends with your error. If the call is
 * over first, the stream is closed before END: its producer_destroy tells.
 */

/**
 * Call a client-streaming method: send `requests`, and wait for the response.
 * A request stream that says BLOCKED is waited for, until its ready() (which
 * some other thread must then call) or the end of the call.
 */
ProtobufCGrpc2SyncCallResult protobuf_c_grpc2_sync_call_streaming_input(
	ProtobufCService *service, unsigned method_index,
	ProtobufCPullStream *requests);

/**
 * Call a bidirectional method. The stream returned is as for
 * _call_streaming_output(), and requests are read, and sent, only while a
 * thread is in its get_message() (on that thread). So to wait for a response
 * before the next request, have `requests` say BLOCKED, and once you have it,
 * call ready() before asking for more. Closing the stream returned closes
 * `requests`, if that has not happened already.
 */
ProtobufCPullStream *protobuf_c_grpc2_sync_call_streaming(
	ProtobufCService *service, unsigned method_index,
	ProtobufCPullStream *requests);

/* ------------------------------------------------------------------ */
/* Statistics (see protobuf-c-grpc2-stats.h) */

/**
 * A snapshot of what the server has counted: calls and messages in total and
 * (with the default factory) for every method of its services that has had a
 * call, and its connections. A server counts a call from the moment it knows the method, so
 * calls an authenticator turns down count as failed; requests for services or
 * methods it does not have are not counted. Give the snapshot back with
 * protobuf_c_grpc2_server_free_stats() (it is the server's updater that frees
 * it, so do that before the server is freed).
 *
 * Like everything else about a server, to be called on the loop thread. NULL
 * if out of memory.
 */
ProtobufCGrpc2Stats *protobuf_c_grpc2_server_get_stats(
	ProtobufCGrpc2Server *server);
void protobuf_c_grpc2_server_free_stats(ProtobufCGrpc2Server *server,
					ProtobufCGrpc2Stats *stats);

/**
 * The same for a client. Its per-method counters cover the services it has
 * handed out handles for with protobuf_c_grpc2_client_get_service(), adding
 * up all the handles of a service and all its connections. A call counts from
 * the moment it is invoked, including one that fails at once, as when the
 * client is backing off after a failed connection attempt (with a
 * `thread_safe` client, calls made on other threads count when the loop
 * thread takes them up).
 */
ProtobufCGrpc2Stats *protobuf_c_grpc2_client_get_stats(
	ProtobufCGrpc2Client *client);
void protobuf_c_grpc2_client_free_stats(ProtobufCGrpc2Client *client,
					ProtobufCGrpc2Stats *stats);

#ifdef __cplusplus
}
#endif

#endif /* PROTOBUF_C_GRPC2_H */
