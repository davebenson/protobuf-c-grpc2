/* Private to the core library. */
#ifndef PROTOBUF_C_GRPC2_INTERNAL_H
#define PROTOBUF_C_GRPC2_INTERNAL_H

#include <stdbool.h>
#include <pthread.h>
#include <stdatomic.h>
#include <string.h>

#include "protobuf-c-grpc2.h"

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
};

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

/* ---- statistics (stats.c) ---- */

/* The counters of one method; see ProtobufCGrpc2MethodStats. `started` less
 * `completed` is the number of calls pending. */
typedef struct MethodCounters {
	_Atomic uint64_t started, completed, failed, inbound, outbound;
} MethodCounters;

typedef struct ServiceStats {
	const ProtobufCServiceDescriptor *descriptor;
	MethodCounters *methods;	/* one per method of the descriptor */
	size_t n_methods;
} ServiceStats;

typedef struct StatsTable StatsTable;

StatsTable *protobuf_c_grpc2__stats_new(void);
void protobuf_c_grpc2__stats_free(StatsTable *table);
/* The entry of a service descriptor, made if need be; NULL if out of memory.
 * Entries stay where they are until the table is freed. */
ServiceStats *protobuf_c_grpc2__stats_service(StatsTable *table,
					      const ProtobufCServiceDescriptor *d);
int protobuf_c_grpc2__stats_foreach(StatsTable *table,
				    ProtobufCGrpc2MethodStatsFn fn, void *data);

static inline void
protobuf_c_grpc2__stat_inc(_Atomic uint64_t *counter)
{
	atomic_fetch_add(counter, 1);
}

/* A call that failed before it could begin (nothing to count it with). */
static inline void
protobuf_c_grpc2__stat_instant_failure(MethodCounters *mc)
{
	if (mc != NULL) {
		protobuf_c_grpc2__stat_inc(&mc->started);
		protobuf_c_grpc2__stat_inc(&mc->completed);
		protobuf_c_grpc2__stat_inc(&mc->failed);
	}
}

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
	ProtobufCService **services;
	size_t n_services;
	StatsTable *stats;		/* one entry per service ... */
	ServiceStats **service_stats;	/* ... and its place, parallel to `services` */

	/* Set up by protobuf_c_grpc2_server_new() when it is given an I/O
	 * system; NULL io means a plain registry for the sans-I/O API. */
	ProtobufCGrpc2IoSystem *io;
	ProtobufCGrpc2SecureTransportSystem *sts;
	ProtobufCGrpc2ConnOptions conn_options;
	ConnPump *conns;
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
};

/* server.c */
void protobuf_c_grpc2__server_free_registry(ProtobufCGrpc2Server *server);
void protobuf_c_grpc2__server_release_auth(ProtobufCGrpc2Server *server);
void protobuf_c_grpc2__server_shared_unref(ServerShared *shared);
/* The closure to give a handler instead of the call's own, for a thread_safe
 * server: NULL (and the call carries on) if it cannot be allocated. */
void *protobuf_c_grpc2__safe_closure_new(ServerShared *shared, struct Call *call,
					 const ProtobufCMessageDescriptor *output,
					 bool output_streaming);
void protobuf_c_grpc2__safe_closure(const ProtobufCMessage *msg, void *data);
/* protobuf-c-grpc2.c: the call's own response closure, for the loop thread */
void protobuf_c_grpc2__server_respond(struct Call *call, const ProtobufCMessage *msg);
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

/* A thread_safe client, called from a thread other than its home thread. */
int protobuf_c_grpc2__client_is_foreign(const ProtobufCGrpc2Client *client);
ProtobufCInputStream *protobuf_c_grpc2__client_invoke_foreign(
	ProtobufCGrpc2Client *client, ProtobufCService *service,
	unsigned index_and_flags, uint64_t timeout_ms,
	const ProtobufCMessage *input, ProtobufCClosure closure,
	void *closure_data);
/* What client_invoke does on the loop thread, with the timeout to use. */
ProtobufCInputStream *protobuf_c_grpc2__client_invoke_local(
	ProtobufCService *service, uint64_t timeout_ms,
	unsigned index_and_flags, const ProtobufCMessage *input,
	ProtobufCClosure closure, void *closure_data);

/* the client's statistics table */
StatsTable *protobuf_c_grpc2__client_stats(ProtobufCGrpc2Client *client);

/* protobuf-c-grpc2.c: a client service handle bound to a client */
ProtobufCService *protobuf_c_grpc2__client_service_new(
	ProtobufCGrpc2Client *client, const ProtobufCServiceDescriptor *d,
	uint64_t timeout_ms);
void protobuf_c_grpc2__client_service_free(ProtobufCService *service);

#endif
