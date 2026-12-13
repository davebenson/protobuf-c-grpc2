/* Private to the core library. */
#ifndef PROTOBUF_C_GRPC2_INTERNAL_H
#define PROTOBUF_C_GRPC2_INTERNAL_H

#include <stdbool.h>
#include <pthread.h>
#include <string.h>

#include "protobuf-c-grpc2.h"
#include "protobuf-c-grpc2-conn.h"
#include "protobuf-c-grpc2-synchronous.h"
#include "protobuf-c-grpc2-idmap.h"

/*
 * Copy a caller's options struct (whose first member is its struct_size)
 * into a zeroed, current-size one, reading only as many bytes as the caller
 * says it has. Returns -1 if the caller gave no usable struct_size.
 */
static inline int
protobuf_c_grpc2__copy_options(void *dst, size_t dst_size, const void *src,
			       size_t src_size)
{
	if (src_size < sizeof(size_t))
		return -1;
	memset(dst, 0, dst_size);
	memcpy(dst, src, src_size < dst_size ? src_size : dst_size);
	*(size_t *) dst = dst_size;
	return 0;
}
#define PROTOBUF_C_GRPC2__COPY_OPTIONS(dst, src) \
	protobuf_c_grpc2__copy_options((dst), sizeof *(dst), (src), \
				       (src)->struct_size)

/* The identity of the TLS peer, once the handshake is done (NULL: none). */
void protobuf_c_grpc2__conn_set_peer(ProtobufCGrpc2Conn *conn, const char *peer);
/* Why a connection failed, for the calls that end with it: the TLS failure
 * and/or the I/O failure, copied with their strings, and the message those
 * calls are given. The first of each kind that is set is kept. */
typedef struct ProtobufCGrpc2__Failure {
	bool has_tls, has_io;
	ProtobufCGrpc2TlsFailure tls;
	ProtobufCGrpc2IoFailure io;
	char tls_library[16], tls_message[256];
	char io_adapter[16], io_message[160], io_host[256];
	char text[640];
} ProtobufCGrpc2__Failure;

void protobuf_c_grpc2__failure_set_tls(ProtobufCGrpc2__Failure *f,
				       const ProtobufCGrpc2TlsFailure *tls);
void protobuf_c_grpc2__failure_set_io(ProtobufCGrpc2__Failure *f,
				      const ProtobufCGrpc2IoFailure *io);
/* Describe `error`, which `io` passed to `connected` or `eof`, as an I/O
 * failure of `operation` (unless the adapter says it was resolving): `host`
 * and `port` are what was being connected to (port 0: `host` has it). */
void protobuf_c_grpc2__failure_describe_io(ProtobufCGrpc2__Failure *f,
					   ProtobufCGrpc2IoSystem *io, int error,
					   ProtobufCGrpc2IoOperation operation,
					   const char *host, unsigned port);
/* A connection attempt that took too long. */
void protobuf_c_grpc2__failure_set_connect_timeout(ProtobufCGrpc2__Failure *f,
						   const char *host, unsigned port);
void protobuf_c_grpc2__failure_copy(ProtobufCGrpc2__Failure *to,
				    const ProtobufCGrpc2__Failure *from);
/* The details of a failure, as they are added to errors. */
void protobuf_c_grpc2__error_add_failure(ProtobufCError *error,
					 const ProtobufCGrpc2__Failure *f);

/* The TLS session failed, or the connection did (see above): calls that end
 * with the connection carry this as details of their error. */
void protobuf_c_grpc2__conn_set_tls_failure(ProtobufCGrpc2Conn *conn,
					    const ProtobufCGrpc2TlsFailure *failure);
void protobuf_c_grpc2__conn_describe_io_failure(ProtobufCGrpc2Conn *conn,
						ProtobufCGrpc2IoSystem *io, int error,
						ProtobufCGrpc2IoOperation operation,
						const char *host, unsigned port);
void protobuf_c_grpc2__conn_set_connect_timeout(ProtobufCGrpc2Conn *conn,
						const char *host, unsigned port);
const ProtobufCGrpc2__Failure *protobuf_c_grpc2__conn_failure(const ProtobufCGrpc2Conn *conn);
/* What the client last failed at, for calls made while it backs off: NULL if
 * it has not. */
const ProtobufCGrpc2__Failure *protobuf_c_grpc2__client_last_failure(
	const ProtobufCGrpc2Client *client);

/* ---- connection pump (pump.c): moves bytes between an I/O stream, an
 * optional TLS session and a ProtobufCGrpc2Conn. Used by servers and by
 * clients. ---- */

typedef struct ConnPump ConnPump;

struct ConnPump {
	ProtobufCGrpc2IoSystem *io;
	void *stream;
	ProtobufCGrpc2Conn *conn;
	ProtobufCGrpc2SecureTransport *tls;
	void *timer;
	ConnPump *next, **pprev;	/* for the owner's use */
	bool closing;
	bool alpn_checked;
	bool established;		/* application bytes were received */
	/* The stream is closed: on_closing is called before the connection is
	 * freed (so the owner can stop using it), and on_closed after
	 * everything has been freed. */
	void (*on_closing)(ConnPump *pump, void *arg);
	void (*on_closed)(void *arg, bool established);
	void *arg;
	/* An owner of many connections gives them a list of those that need
	 * flushing (NULL: it flushes without asking). `dirty_pprev` is NULL
	 * while the pump is not on it. */
	ConnPump **dirty_list;
	ConnPump *dirty_next, **dirty_pprev;
};

/* Put the pump on its owner's list of pumps to flush, if it has one. */
void protobuf_c_grpc2__pump_mark(ConnPump *pump);
/* Take it off. */
void protobuf_c_grpc2__pump_unmark(ConnPump *pump);

/* protobuf-c-grpc2.c: `wake` is called when something is queued for the
 * peer from outside conn_read() and conn_handle_expiry(), or maybe is. */
void protobuf_c_grpc2__conn_set_wake(ProtobufCGrpc2Conn *conn,
				     void (*wake)(void *), void *data);

/* Takes over `stream`, `conn` and `tls` (which may be NULL) and starts
 * reading. On failure returns NULL, having closed `stream` but not freed
 * `conn` or `tls`. */
ConnPump *protobuf_c_grpc2__pump_new(
	ProtobufCGrpc2IoSystem *io, void *stream, ProtobufCGrpc2Conn *conn,
	ProtobufCGrpc2SecureTransport *tls,
	void (*on_closing)(ConnPump *, void *),
	void (*on_closed)(void *, bool), void *arg);
void protobuf_c_grpc2__pump_flush(ConnPump *pump);
void protobuf_c_grpc2__pump_close(ConnPump *pump);

/* ---- servers ---- */

struct Call;	/* one RPC; defined in protobuf-c-grpc2.c */

/* thread_safe servers: shared by the server and by the response closures that
 * handlers hold, so that a closure may outlive the server. Only the loop
 * thread touches `refs`. */
typedef struct ServerShared {
	int refs;
	ProtobufCGrpc2IoSystem *io;	/* released when the last reference goes */
	pthread_t home;			/* the thread that created the server */
} ServerShared;

struct ProtobufCGrpc2Server {
	ProtobufCAsyncSvc **services;
	size_t n_services;
	ProtobufCGrpc2ServerStatsUpdater *stats;

	/* Set up by protobuf_c_grpc2_server_new() when it is given an I/O
	 * system; NULL io means a plain registry for the sans-I/O API. */
	ProtobufCGrpc2IoSystem *io;
	ProtobufCGrpc2SecureTransportSystem *sts;
	ProtobufCGrpc2ConnOptions conn_options;
	char *server_header;		/* conn_options.server_header's */
	const ProtobufCGrpc2Compressor **compressors;	/* conn_options's */
	ConnPump *conns;
	ConnPump *dirty;		/* those of them to flush */
	size_t n_conns;
	void **listeners;
	size_t n_listeners;
	void *hook;
	bool shutting_down;
	ServerShared *shared;		/* thread_safe servers only */

	/* optional authenticator; the lower case names of the headers it wants
	 * are copied here */
	ProtobufCGrpc2ServerAuth *auth;
	char **auth_names;
	size_t n_auth_names;

	/* the reflection service, if the options asked for it */
	struct ProtobufCGrpc2Reflection *reflection;
};

/* reflection.c: register the reflection services with the server (-1 on
 * failure), and free what that made. */
int protobuf_c_grpc2__server_add_reflection(ProtobufCGrpc2Server *server);

/* server.c */
void protobuf_c_grpc2__server_free_registry(ProtobufCGrpc2Server *server);
void protobuf_c_grpc2__server_release_auth(ProtobufCGrpc2Server *server);
void protobuf_c_grpc2__server_shared_unref(ServerShared *shared);
/* The closure to give a handler instead of the call's own, for a thread_safe
 * server: NULL (and the call carries on) if it cannot be allocated. */
void *protobuf_c_grpc2__safe_closure_new(ServerShared *shared, struct Call *call,
					 const ProtobufCMessageDescriptor *output);
void protobuf_c_grpc2__safe_closure(const ProtobufCMessage *msg,
				    const ProtobufCError *error, void *data);

/* A server call's stream of responses: what stands between the handler, which
 * writes it, and the call. `shared` is NULL unless the server is thread_safe,
 * and then the handler may write from any thread. */
typedef struct ResponseStream ResponseStream;
/* NULL if out of memory; `*stream` is the one to give the handler. */
ResponseStream *protobuf_c_grpc2__responses_new(
	ServerShared *shared, struct Call *call,
	const ProtobufCMessageDescriptor *output, ProtobufCPushStream **stream);
/* Tell the handler, if it has not finished the stream, that no more is wanted.
 * Loop thread only. */
void protobuf_c_grpc2__responses_cancel(ResponseStream *rs);
/* Call the stream's pause(), if it is unfinished and has one: else false.
 * Loop thread only. */
bool protobuf_c_grpc2__responses_pause(ResponseStream *rs, bool paused);

/* protobuf-c-grpc2.c, for the loop thread: the outcome of a call with one
 * response; and for a stream of responses, one of them, and its finish
 * (`error` is NULL for end()). */
void protobuf_c_grpc2__server_respond(struct Call *call,
				      const ProtobufCMessage *msg,
				      const ProtobufCError *error);
void protobuf_c_grpc2__server_stream_message(struct Call *call,
					     const ProtobufCMessage *msg);
void protobuf_c_grpc2__server_stream_done(struct Call *call,
					  const ProtobufCError *error);
void protobuf_c_grpc2__server_io_free(ProtobufCGrpc2Server *server);

/* ---- clients (client.c, used by protobuf-c-grpc2.c) ---- */

/* The connection to use for a new call, starting one if needed; NULL while
 * the client is backing off after a failed connection attempt. */
ProtobufCGrpc2Conn *protobuf_c_grpc2__client_acquire_conn(
	ProtobufCGrpc2Client *client);
const ProtobufCGrpc2ConnOptions *protobuf_c_grpc2__client_options(
	const ProtobufCGrpc2Client *client);
/* the client's call credentials and I/O system (NULL: no credentials) */
ProtobufCGrpc2CallCredentials *protobuf_c_grpc2__client_credentials(
	const ProtobufCGrpc2Client *client);
ProtobufCGrpc2IoSystem *protobuf_c_grpc2__client_io(
	const ProtobufCGrpc2Client *client);

/* `goaway(data)` is called when a client connection's server asks for no more
 * calls on it. */
void protobuf_c_grpc2__conn_set_goaway(ProtobufCGrpc2Conn *conn,
				       void (*goaway)(void *), void *data);

/* A client service handle, or a caller around one, taken apart. */
typedef struct {
	ProtobufCAsyncSvc *handle;	/* the client service handle */
	ProtobufCGrpc2Client *client;	/* NULL: a handle of a connection */
	uint64_t timeout_ms;
	ProtobufCGrpc2BeginCallFn begin_call;
	void *begin_data;
	ProtobufCGrpc2StatusFn status_fn;
	void *status_data;
	/* set for a call handed from another thread to the loop */
	int64_t call_id;		/* nonzero: begin_call has run */
	bool cancelled;			/* before the loop took it up */
} ProtobufCGrpc2__Target;

/* build the info structs and call `fn` (not NULL) with them */
void protobuf_c_grpc2__tell_begin(const ProtobufCGrpc2__Target *target,
				  int64_t call_id,
				  const ProtobufCSvcMethodDescriptor *method);
/* a new call ID of the client's; any thread */
int64_t protobuf_c_grpc2__client_new_call_id(ProtobufCGrpc2Client *client);
/* The table a client connection lists its calls in, by ID, while they are
 * under way: its own, unless it is told to share its client's. */
void protobuf_c_grpc2__conn_set_ids(ProtobufCGrpc2Conn *conn,
				    ProtobufCGrpc2__IdMap *ids);
/* cancel a call found in such a table */
void protobuf_c_grpc2__call_cancel(struct Call *call);
/* stop, or resume, giving a client call's stream more window */
void protobuf_c_grpc2__call_set_paused(struct Call *call, bool paused);
/* the same by ID, from any thread of a thread_safe client */
void protobuf_c_grpc2__client_set_paused(ProtobufCGrpc2Client *client,
					 int64_t call_id, bool paused);
/* Call `fn(data)`, once, on the loop thread, when what has been queued to be
 * sent on the call has gone out, or the call is over. */
void protobuf_c_grpc2__call_on_drained(struct Call *call, void (*fn)(void *),
				       void *data);
/* the same by ID, from any thread; -1 (and `fn` not to be called) on failure */
int protobuf_c_grpc2__client_on_drained(ProtobufCGrpc2Client *client,
					int64_t call_id, void (*fn)(void *),
					void *data);
size_t protobuf_c_grpc2__client_max_pending(
	const ProtobufCGrpc2Client *client);

/* -1 if `service` is neither */
int protobuf_c_grpc2__resolve(ProtobufCAsyncSvc *service,
			      ProtobufCGrpc2__Target *target);
/* Start a call, on this thread or by way of the loop as need be. `data` is
 * what invoke() was given. */
void protobuf_c_grpc2__invoke(const ProtobufCGrpc2__Target *target,
			      const ProtobufCAsyncInvokeData *data);

/* A thread_safe client, called from a thread other than its loop thread: its
 * home thread, or, for a sync client, any but the one running the shared loop. */
int protobuf_c_grpc2__client_is_foreign(const ProtobufCGrpc2Client *client);

/* ---- waiting (sync.c) ---- */

/* client.c, for sync.c */
void protobuf_c_grpc2__client_set_sync(ProtobufCGrpc2Client *client);
void protobuf_c_grpc2__client_set_max_pending(ProtobufCGrpc2Client *client,
					      size_t n);
void protobuf_c_grpc2__client_set_finalized_flag(ProtobufCGrpc2Client *client,
						 bool *flag);
/* this thread is running the loop that the sync clients share (or is not) */
void protobuf_c_grpc2__set_driving(bool is_driving);
void protobuf_c_grpc2__client_invoke_foreign(
	const ProtobufCGrpc2__Target *target, const ProtobufCAsyncInvokeData *data);
/* What client_invoke does on the loop thread. For a call made on another
 * thread the streams have been wired up there already, and `foreign` says so. */
void protobuf_c_grpc2__client_invoke_local(
	const ProtobufCGrpc2__Target *target, const ProtobufCAsyncInvokeData *data,
	bool foreign);

/* A call that never got under way: tell all who are to be told. The caller
 * has seen to a stream of requests (see protobuf_c_grpc2__refuse_requests). */
void protobuf_c_grpc2__fail_unstarted(
	const ProtobufCGrpc2__Target *target,
	ProtobufCGrpc2CallDoneFn on_call_done, void *user_data,
	const ProtobufCSvcMethodDescriptor *method,
	const ProtobufCAsyncInvokeData *data, int code, const char *message);
/* The same, with the failure that made it so (a connection that could not be
 * made, say), which the error carries as details. `why` may be NULL. */
void protobuf_c_grpc2__fail_unstarted_why(
	const ProtobufCGrpc2__Target *target,
	ProtobufCGrpc2CallDoneFn on_call_done, void *user_data,
	const ProtobufCSvcMethodDescriptor *method,
	const ProtobufCAsyncInvokeData *data, int code, const char *message,
	const ProtobufCGrpc2__Failure *why);
/* A stream of requests of a call that will not happen: whatever is written to
 * it is dropped. NULL is ignored. */
void protobuf_c_grpc2__refuse_requests(ProtobufCPushStream *requests);

/* Deadlines (and cancellations) of calls on a connection that has no stream
 * under it yet: ns until the next, or -1; and act on those that are due. */
int64_t protobuf_c_grpc2__conn_calls_timeout_ns(const ProtobufCGrpc2Conn *conn);
void protobuf_c_grpc2__conn_expire_calls(ProtobufCGrpc2Conn *conn);

/* the client's stats updater (the base of it) */
ProtobufCGrpc2StatsUpdater *protobuf_c_grpc2__client_stats_updater(
	ProtobufCGrpc2Client *client);

/* protobuf-c-grpc2.c: a client service handle bound to a client */
ProtobufCAsyncSvc *protobuf_c_grpc2__client_service_new(
	ProtobufCGrpc2Client *client, const ProtobufCSvcDescriptor *d,
	uint64_t timeout_ms);
void protobuf_c_grpc2__client_service_free(ProtobufCAsyncSvc *service);

/* A copy of a message and everything it owns, in one allocation (so a single
 * free() releases it, and the default allocator is what made it). NULL if
 * there is no memory. */
ProtobufCMessage *protobuf_c_grpc2_message_copy(const ProtobufCMessage *message,
						ProtobufCAllocator *allocator);

#endif
