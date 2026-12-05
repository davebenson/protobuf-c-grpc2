/*
 * The client "channel": creation, lazy connect, queued calls,
 * reconnect and backoff on top of the pluggable I/O and TLS interfaces.
 */
#include <stdbool.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "protobuf-c-grpc2-internal.h"

#define DEFAULT_BACKOFF_INITIAL_MS 1000u
#define DEFAULT_BACKOFF_MAX_MS 120000u
#define DEFAULT_CONNECT_TIMEOUT_MS 20000u

/* ------------------------------------------------------------------ */
/* creation */

static char *
dup_or_null(const char *s)
{
	size_t n;
	char *r;

	if (s == NULL)
		return NULL;
	n = strlen(s) + 1;
	r = malloc(n);
	if (r != NULL)
		memcpy(r, s, n);
	return r;
}

/* ------------------------------------------------------------------ */
/* the client */

enum { C_IDLE, C_CONNECTING, C_READY, C_BACKOFF };

struct Op;

struct ProtobufCGrpc2Client {
	ProtobufCGrpc2IoSystem *io;
	ProtobufCGrpc2SecureTransportSystem *sts;
	ProtobufCGrpc2CallCredentials *credentials;
	char *host;
	unsigned port;
	char *server_name;
	char *authority;
	char *scheme;
	ProtobufCGrpc2ConnOptions options;	/* authority/scheme filled in */
	uint64_t backoff_initial_ms, backoff_max_ms, connect_timeout_ms;
	uint64_t backoff_ms;			/* the current backoff delay */

	int state;
	ProtobufCGrpc2Conn *conn;		/* while CONNECTING or READY */
	ConnPump *pump;
	void *connect_handle;
	void *connect_timer, *backoff_timer, *hook;
	void *call_timer;	/* call deadlines while there is no stream */
	size_t pending_closes;			/* pumps still closing */
	ConnPump *draining;	/* connections finishing their last calls */
	atomic_int_least64_t last_call_id;

	ProtobufCService **handles;
	size_t n_handles;
	ProtobufCGrpc2ClientStatsUpdater *stats;
	bool shutting_down;

	/* thread_safe clients: calls from other threads are posted to the
	 * loop. `mu` guards the two fields below, the only state that other
	 * threads touch. */
	bool thread_safe;
	struct Op *queued;	/* calls posted, not yet run; under `mu` */
	pthread_t home;			/* the thread that created the client */
	pthread_mutex_t mu;
	size_t pending_posts;		/* posted, not yet run */
	bool accepting;			/* 0 once client_free() has begun */
};

ProtobufCGrpc2StatsUpdater *
protobuf_c_grpc2__client_stats_updater(ProtobufCGrpc2Client *client)
{
	return &client->stats->base;
}

ProtobufCGrpc2Stats *
protobuf_c_grpc2_client_get_stats(ProtobufCGrpc2Client *client)
{
	if (client == NULL)
		return NULL;
	return client->stats->base.get_stats(&client->stats->base);
}

void
protobuf_c_grpc2_client_free_stats(ProtobufCGrpc2Client *client,
				   ProtobufCGrpc2Stats *stats)
{
	if (client != NULL && stats != NULL)
		client->stats->base.free_stats(&client->stats->base, stats);
}

const ProtobufCGrpc2ConnOptions *
protobuf_c_grpc2__client_options(const ProtobufCGrpc2Client *client)
{
	return &client->options;
}

ProtobufCGrpc2CallCredentials *
protobuf_c_grpc2__client_credentials(const ProtobufCGrpc2Client *client)
{
	return client->credentials;
}

ProtobufCGrpc2IoSystem *
protobuf_c_grpc2__client_io(const ProtobufCGrpc2Client *client)
{
	return client->io;
}

ProtobufCGrpc2Client *
protobuf_c_grpc2_client_new(const ProtobufCGrpc2ClientOptions *options)
{
	ProtobufCGrpc2ClientOptions o;
	ProtobufCGrpc2Client *c;
	ProtobufCGrpc2StatsUpdaterFactory *factory;
	char text[300];

	if (options == NULL ||
	    PROTOBUF_C_GRPC2__COPY_OPTIONS(&o, options) != 0)
		return NULL;
	if (o.io == NULL || o.host == NULL)
		return NULL;
	if (o.thread_safe && o.io->post == NULL)
		return NULL;
	/* credentials would travel in the clear */
	if (o.credentials != NULL && o.credentials->get == NULL)
		return NULL;
	if (o.credentials != NULL && o.secure_transport == NULL &&
	    !o.allow_insecure_credentials)
		return NULL;
	c = calloc(1, sizeof(*c));
	if (c == NULL)
		return NULL;
	if (o.thread_safe && pthread_mutex_init(&c->mu, NULL) != 0) {
		free(c);
		return NULL;
	}
	c->thread_safe = o.thread_safe != 0;
	factory = o.stats_factory != NULL ? o.stats_factory
					  : protobuf_c_grpc2_stats_factory_default();
	c->stats = factory->new_client(factory);
	if (c->stats == NULL) {
		if (c->thread_safe)
			pthread_mutex_destroy(&c->mu);
		free(c);
		return NULL;
	}
	c->home = pthread_self();
	c->accepting = true;
	c->host = dup_or_null(o.host);
	c->port = o.port;
	c->server_name = dup_or_null(o.server_name != NULL ? o.server_name : o.host);
	c->scheme = dup_or_null(o.secure_transport != NULL ? "https" : "http");
	if (o.authority != NULL) {
		c->authority = dup_or_null(o.authority);
	} else {
		snprintf(text, sizeof text, "%s:%u", o.host, o.port);
		c->authority = dup_or_null(text);
	}
	if (c->host == NULL || c->server_name == NULL || c->scheme == NULL ||
	    c->authority == NULL) {
		/* io and secure_transport stay with the caller */
		free(c->host);
		free(c->server_name);
		free(c->scheme);
		free(c->authority);
		if (c->stats->base.destroy != NULL)
			c->stats->base.destroy(&c->stats->base);
		if (c->thread_safe)
			pthread_mutex_destroy(&c->mu);
		free(c);
		return NULL;
	}
	c->options.struct_size = sizeof c->options;
	c->options.max_message_size = o.max_message_size;
	c->options.default_timeout_ms = o.default_timeout_ms;
	c->options.on_call_done = o.on_call_done;
	c->options.keepalive_time_ms = o.keepalive_time_ms;
	c->options.keepalive_timeout_ms = o.keepalive_timeout_ms;
	c->options.keepalive_without_calls = o.keepalive_without_calls;
	c->options.user_data = o.user_data;
	c->options.authority = c->authority;
	c->options.scheme = c->scheme;
	c->backoff_initial_ms = o.initial_backoff_ms ? o.initial_backoff_ms
		: DEFAULT_BACKOFF_INITIAL_MS;
	c->backoff_max_ms = o.max_backoff_ms ? o.max_backoff_ms
		: DEFAULT_BACKOFF_MAX_MS;
	if (c->backoff_max_ms < c->backoff_initial_ms)
		c->backoff_max_ms = c->backoff_initial_ms;
	c->connect_timeout_ms = o.connect_timeout_ms ? o.connect_timeout_ms
		: DEFAULT_CONNECT_TIMEOUT_MS;
	c->io = o.io;
	if (c->io->ref != NULL)
		c->io->ref(c->io);	/* else ownership is transferred */
	c->sts = o.secure_transport;
	if (c->sts != NULL && c->sts->ref != NULL)
		c->sts->ref(c->sts);	/* else ownership is transferred */
	c->credentials = o.credentials;
	if (c->credentials != NULL && c->credentials->ref != NULL)
		c->credentials->ref(c->credentials);	/* else transferred */
	c->state = C_IDLE;
	return c;
}

/* timers and the flush hook are created when first needed */

static void client_connect_timeout(void *arg);
static void client_backoff_done(void *arg);
static void client_hook(void *arg);
static void client_call_timeout(void *arg);

static int
client_setup(ProtobufCGrpc2Client *c)
{
	if (c->hook != NULL)
		return 0;
	c->connect_timer = c->io->timer_new(c->io, client_connect_timeout, c);
	c->backoff_timer = c->io->timer_new(c->io, client_backoff_done, c);
	c->call_timer = c->io->timer_new(c->io, client_call_timeout, c);
	c->hook = c->io->add_iteration_hook(c->io, client_hook, c);
	return (c->connect_timer && c->backoff_timer && c->call_timer &&
		c->hook) ? 0 : -1;
}

static void
client_hook(void *arg)
{
	ProtobufCGrpc2Client *c = arg;
	int64_t t = -1;
	ConnPump *p, *next;

	for (p = c->draining; p != NULL; p = next) {
		next = p->next;
		protobuf_c_grpc2__pump_flush(p);
	}
	if (c->pump != NULL)		/* its timer sees to the calls too */
		protobuf_c_grpc2__pump_flush(c->pump);
	else if (c->conn != NULL)	/* still connecting */
		t = protobuf_c_grpc2__conn_calls_timeout_ns(c->conn);
	if (c->call_timer == NULL)
		return;
	if (t < 0)
		c->io->timer_stop(c->io, c->call_timer);
	else
		c->io->timer_start(c->io, c->call_timer,
				   t > 0 ? (uint64_t) t / 1000000u + 1 : 0);
}

static void
client_call_timeout(void *arg)
{
	ProtobufCGrpc2Client *c = arg;

	if (c->pump == NULL && c->conn != NULL && !c->shutting_down)
		protobuf_c_grpc2__conn_expire_calls(c->conn);
}

static void
client_finalize_if_done(ProtobufCGrpc2Client *c)
{
	size_t i;

	if (!c->shutting_down || c->pending_closes > 0 || c->connect_handle != NULL)
		return;
	if (c->thread_safe) {
		size_t pending;

		pthread_mutex_lock(&c->mu);
		pending = c->pending_posts;
		pthread_mutex_unlock(&c->mu);
		if (pending > 0)
			return;		/* the last posted function finalizes */
		pthread_mutex_destroy(&c->mu);
	}
	if (c->hook != NULL)
		c->io->remove_iteration_hook(c->io, c->hook);
	if (c->connect_timer != NULL)
		c->io->timer_free(c->io, c->connect_timer);
	if (c->backoff_timer != NULL)
		c->io->timer_free(c->io, c->backoff_timer);
	if (c->call_timer != NULL)
		c->io->timer_free(c->io, c->call_timer);
	if (c->io->destroy != NULL)
		c->io->destroy(c->io);
	if (c->sts != NULL && c->sts->destroy != NULL)
		c->sts->destroy(c->sts);
	if (c->credentials != NULL && c->credentials->destroy != NULL)
		c->credentials->destroy(c->credentials);
	for (i = 0; i < c->n_handles; i++)
		protobuf_c_grpc2__client_service_free(c->handles[i]);
	free(c->handles);
	if (c->stats->base.destroy != NULL)
		c->stats->base.destroy(&c->stats->base);
	free(c->host);
	free(c->server_name);
	free(c->authority);
	free(c->scheme);
	free(c);
}

/* The next backoff delay: initial, then x1.6 up to the maximum. */
static uint64_t
client_next_backoff(ProtobufCGrpc2Client *c)
{
	if (c->backoff_ms == 0)
		c->backoff_ms = c->backoff_initial_ms;
	else
		c->backoff_ms = c->backoff_ms * 16 / 10;
	if (c->backoff_ms > c->backoff_max_ms)
		c->backoff_ms = c->backoff_max_ms;
	if (c->backoff_ms == 0)
		c->backoff_ms = 1;
	return c->backoff_ms;
}

static void
client_enter_backoff(ProtobufCGrpc2Client *c)
{
	c->state = C_BACKOFF;
	if (c->backoff_timer != NULL)
		c->io->timer_start(c->io, c->backoff_timer, client_next_backoff(c));
}

static void
client_backoff_done(void *arg)
{
	ProtobufCGrpc2Client *c = arg;
	if (c->state == C_BACKOFF)
		c->state = C_IDLE;
}

/* A connection attempt failed before a pump existed. */
static void
client_attempt_failed(ProtobufCGrpc2Client *c)
{
	ProtobufCGrpc2Conn *conn = c->conn;

	if (!c->shutting_down)
		c->stats->connect_failed(c->stats);
	c->conn = NULL;
	if (!c->shutting_down)
		client_enter_backoff(c);
	else
		c->state = C_IDLE;
	/* completes the queued calls with UNAVAILABLE */
	if (conn != NULL)
		protobuf_c_grpc2_conn_free(conn);
}

static void
client_connect_timeout(void *arg)
{
	ProtobufCGrpc2Client *c = arg;

	if (c->state != C_CONNECTING || c->connect_handle == NULL)
		return;
	c->io->cancel_connect(c->io, c->connect_handle);
	c->connect_handle = NULL;
	client_attempt_failed(c);
	client_finalize_if_done(c);
}

static void
client_pump_closing(ConnPump *p, void *arg)
{
	ProtobufCGrpc2Client *c = arg;

	/* Stop using the connection before it is freed (freeing completes the
	 * calls in flight, whose callbacks may start new calls). */
	if (p != c->pump) {		/* one that was draining */
		*p->pprev = p->next;
		if (p->next != NULL)
			p->next->pprev = p->pprev;
		return;
	}
	c->pump = NULL;
	c->conn = NULL;
	if (c->shutting_down) {
		c->state = C_IDLE;
	} else if (p->established) {
		c->state = C_IDLE;	/* a working connection was lost */
		c->backoff_ms = 0;
	} else {
		client_enter_backoff(c);	/* never got an answer */
	}
}

static void
client_pump_closed(void *arg, bool established)
{
	ProtobufCGrpc2Client *c = arg;
	(void) established;
	c->stats->connection_closed(c->stats);
	c->pending_closes--;
	client_finalize_if_done(c);
}

/* The server wants no more calls on this connection: new ones get a new
 * connection, while those under way finish on this one. */
static void
client_goaway(void *arg)
{
	ProtobufCGrpc2Client *c = arg;
	ConnPump *p = c->pump;

	if (p == NULL || c->shutting_down)
		return;
	p->next = c->draining;
	p->pprev = &c->draining;
	if (c->draining != NULL)
		c->draining->pprev = &p->next;
	c->draining = p;
	c->pump = NULL;
	c->conn = NULL;
	c->state = C_IDLE;
	c->backoff_ms = 0;
}

static void
client_connected(void *arg, void *stream, int error)
{
	ProtobufCGrpc2Client *c = arg;
	ProtobufCGrpc2SecureTransport *tls = NULL;
	ConnPump *p;

	c->connect_handle = NULL;
	if (c->connect_timer != NULL)
		c->io->timer_stop(c->io, c->connect_timer);
	if (c->shutting_down) {
		if (stream != NULL)
			c->io->stream_close(c->io, stream);
		client_attempt_failed(c);
		client_finalize_if_done(c);
		return;
	}
	if (error != 0 || stream == NULL) {
		client_attempt_failed(c);
		return;
	}
	if (c->sts != NULL) {
		tls = c->sts->new_client(c->sts, c->server_name);
		if (tls == NULL) {
			c->io->stream_close(c->io, stream);
			client_attempt_failed(c);
			return;
		}
	}
	p = protobuf_c_grpc2__pump_new(c->io, stream, c->conn, tls,
				       client_pump_closing, client_pump_closed, c);
	if (p == NULL) {
		if (tls != NULL)
			tls->vtable->destroy(tls);
		client_attempt_failed(c);
		return;
	}
	c->pump = p;
	protobuf_c_grpc2__conn_set_goaway(c->conn, client_goaway, c);
	c->pending_closes++;
	c->stats->connection_opened(c->stats);
	c->state = C_READY;
}

static int
client_start_connect(ProtobufCGrpc2Client *c)
{
	ProtobufCGrpc2Conn *conn;

	if (client_setup(c) != 0)
		return -1;
	conn = protobuf_c_grpc2_conn_client_new(&c->options);
	if (conn == NULL)
		return -1;
	if (c->io->connect(c->io, c->host, c->port, client_connected, c,
			   &c->connect_handle) != 0) {
		protobuf_c_grpc2_conn_free(conn);
		return -1;
	}
	c->conn = conn;
	c->state = C_CONNECTING;
	if (c->connect_timeout_ms > 0)
		c->io->timer_start(c->io, c->connect_timer, c->connect_timeout_ms);
	return 0;
}

ProtobufCGrpc2Conn *
protobuf_c_grpc2__client_acquire_conn(ProtobufCGrpc2Client *c)
{
	if (c->shutting_down)
		return NULL;
	switch (c->state) {
	case C_CONNECTING:
	case C_READY:
		return c->conn;
	case C_BACKOFF:
		return NULL;
	default:
		break;
	}
	if (client_start_connect(c) != 0) {
		client_enter_backoff(c);
		return NULL;
	}
	return c->conn;
}

ProtobufCService *
protobuf_c_grpc2_client_get_service(ProtobufCGrpc2Client *c,
				    const ProtobufCServiceDescriptor *descriptor)
{
	ProtobufCService *svc;
	ProtobufCService **h;

	if (c->shutting_down)
		return NULL;
	svc = protobuf_c_grpc2__client_service_new(c, descriptor,
						   c->options.default_timeout_ms);
	if (svc == NULL)
		return NULL;
	if (c->stats->base.service_added(&c->stats->base, descriptor) != 0) {
		protobuf_c_grpc2__client_service_free(svc);
		return NULL;
	}
	h = realloc(c->handles, (c->n_handles + 1) * sizeof(*h));
	if (h == NULL) {
		protobuf_c_grpc2__client_service_free(svc);
		return NULL;
	}
	c->handles = h;
	h[c->n_handles++] = svc;
	return svc;
}

void
protobuf_c_grpc2_client_free(ProtobufCGrpc2Client *c)
{
	if (c == NULL || c->shutting_down)
		return;
	if (c->thread_safe) {
		pthread_mutex_lock(&c->mu);
		c->accepting = false;
		pthread_mutex_unlock(&c->mu);
	}
	c->shutting_down = true;
	if (c->connect_handle != NULL) {
		c->io->cancel_connect(c->io, c->connect_handle);
		c->connect_handle = NULL;
	}
	if (c->connect_timer != NULL)
		c->io->timer_stop(c->io, c->connect_timer);
	if (c->backoff_timer != NULL)
		c->io->timer_stop(c->io, c->backoff_timer);
	if (c->call_timer != NULL)
		c->io->timer_stop(c->io, c->call_timer);
	{
		ConnPump *p;

		for (p = c->draining; p != NULL; p = p->next)
			protobuf_c_grpc2__pump_close(p);
	}
	if (c->pump != NULL)
		protobuf_c_grpc2__pump_close(c->pump);
	else if (c->conn != NULL)
		client_attempt_failed(c);	/* queued calls, never connected */
	client_finalize_if_done(c);
}

/* ------------------------------------------------------------------ */
/* calls from other threads */

int
protobuf_c_grpc2__client_is_foreign(const ProtobufCGrpc2Client *c)
{
	return c->thread_safe && !pthread_equal(pthread_self(), c->home);
}

/* The request side of a call started from another thread: what is sent on it
 * is queued behind the call itself, and the loop passes it to the real stream
 * (which only the loop thread touches). */
typedef struct {
	ProtobufCInputStream base;	/* must be first */
	ProtobufCGrpc2Client *client;
	ProtobufCInputStream *real;	/* NULL if the call did not start */
} ForeignSink;

enum { OP_CALL, OP_SEND, OP_END, OP_CANCEL };

typedef struct Op {
	struct Op *queued_next, **queued_pprev;	/* OP_CALL; under `mu` */
	int64_t cancel_id;		/* OP_CANCEL */
	ProtobufCGrpc2Client *client;
	int kind;
	ProtobufCGrpc2__Target target;	/* OP_CALL */
	unsigned index_and_flags;
	ProtobufCClosure closure;
	void *closure_data;
	ForeignSink *sink;		/* OP_SEND, OP_END; OP_CALL if streaming */
	const ProtobufCMessageDescriptor *desc;	/* of the packed message */
	uint8_t *data;
	size_t len;
	bool has_message;
} Op;

/* Off the list of calls waiting for the loop; call with `mu` held. */
static void
op_unqueue(Op *op)
{
	if (op->queued_pprev == NULL)
		return;
	*op->queued_pprev = op->queued_next;
	if (op->queued_next != NULL)
		op->queued_next->queued_pprev = op->queued_pprev;
	op->queued_pprev = NULL;
}

int64_t
protobuf_c_grpc2__client_new_call_id(ProtobufCGrpc2Client *c)
{
	return atomic_fetch_add(&c->last_call_id, 1) + 1;
}

int64_t
protobuf_c_grpc2_client_next_call_id(const ProtobufCGrpc2Client *c)
{
	if (c == NULL || c->thread_safe)
		return 0;
	return atomic_load(&c->last_call_id) + 1;
}

/* On the loop thread: the call is on a connection, or over. */
static void
client_cancel_started(ProtobufCGrpc2Client *c, int64_t call_id)
{
	ConnPump *p;

	if (c->conn != NULL &&
	    protobuf_c_grpc2__conn_cancel_call(c->conn, call_id))
		return;
	for (p = c->draining; p != NULL; p = p->next)
		if (protobuf_c_grpc2__conn_cancel_call(p->conn, call_id))
			return;
}

static void
op_run(void *arg)
{
	Op *op = arg;
	ProtobufCGrpc2Client *c = op->client;
	ProtobufCMessage *m = NULL;

	if (op->kind == OP_CALL) {
		/* from here on it is found among the calls */
		pthread_mutex_lock(&c->mu);
		op_unqueue(op);
		pthread_mutex_unlock(&c->mu);
	}
	if (op->has_message) {
		m = protobuf_c_message_unpack(op->desc, NULL, op->len, op->data);
		if (m == NULL && op->kind == OP_CALL)
			protobuf_c_grpc2__fail_unstarted(
				&op->target, NULL, NULL, NULL, op->closure,
				op->closure_data, PROTOBUF_C_GRPC2_INTERNAL,
				"cannot send request");
	}
	switch (op->kind) {
	case OP_CALL:
		if (!op->has_message || m != NULL) {
			ProtobufCInputStream *real =
				protobuf_c_grpc2__client_invoke_local(
					&op->target, op->index_and_flags, m,
					op->closure, op->closure_data);
			if (op->sink != NULL)
				op->sink->real = real;
			else if (real != NULL)
				real->send(real, NULL);	/* cannot happen */
		}
		break;
	case OP_SEND:
		if (op->sink->real != NULL && m != NULL)
			op->sink->real->send(op->sink->real, m);
		break;
	case OP_END:
		if (op->sink->real != NULL)
			op->sink->real->send(op->sink->real, NULL);
		free(op->sink);
		break;
	case OP_CANCEL:
		client_cancel_started(c, op->cancel_id);
		break;
	}
	if (m != NULL)
		protobuf_c_message_free_unpacked(m, NULL);
	free(op->data);
	free(op);

	/* the client may only go once nothing posted is left to run */
	pthread_mutex_lock(&c->mu);
	c->pending_posts--;
	pthread_mutex_unlock(&c->mu);
	client_finalize_if_done(c);
}

/* Takes `op` on success; on failure the caller still owns it. */
static int
op_post(ProtobufCGrpc2Client *c, Op *op)
{
	pthread_mutex_lock(&c->mu);
	if (!c->accepting) {
		pthread_mutex_unlock(&c->mu);
		return -1;
	}
	c->pending_posts++;
	pthread_mutex_unlock(&c->mu);
	if (c->io->post(c->io, op_run, op) != 0) {
		pthread_mutex_lock(&c->mu);
		c->pending_posts--;
		pthread_mutex_unlock(&c->mu);
		return -1;
	}
	return 0;
}

static Op *
op_new(ProtobufCGrpc2Client *c, int kind, const ProtobufCMessageDescriptor *desc,
       const ProtobufCMessage *msg)
{
	Op *op = calloc(1, sizeof(*op));

	if (op == NULL)
		return NULL;
	op->client = c;
	op->kind = kind;
	if (msg != NULL) {
		size_t n = protobuf_c_message_get_packed_size(msg);

		op->data = malloc(n ? n : 1);
		if (op->data == NULL) {
			free(op);
			return NULL;
		}
		protobuf_c_message_pack(msg, op->data);
		op->len = n;
		op->desc = desc;
		op->has_message = true;
	}
	return op;
}

static protobuf_c_boolean
foreign_sink_send(ProtobufCInputStream *s, const ProtobufCMessage *msg)
{
	ForeignSink *fs = (ForeignSink *) s;
	Op *op = op_new(fs->client, msg != NULL ? OP_SEND : OP_END,
			s->input_descriptor, msg);

	if (op == NULL)
		return 0;
	op->sink = fs;
	if (op_post(fs->client, op) != 0) {
		free(op->data);
		free(op);
		return 0;
	}
	return 1;	/* the end of the stream frees `fs` when it has run */
}

void
protobuf_c_grpc2_client_cancel(ProtobufCGrpc2Client *c, int64_t call_id)
{
	Op *op;

	if (c == NULL || call_id <= 0)
		return;
	if (c->thread_safe) {
		/* a call the loop has yet to take up is marked where it is */
		pthread_mutex_lock(&c->mu);
		for (op = c->queued; op != NULL; op = op->queued_next)
			if (op->target.call_id == call_id)
				break;
		if (op != NULL)
			op->target.cancelled = true;
		pthread_mutex_unlock(&c->mu);
		if (op != NULL)
			return;
		if (protobuf_c_grpc2__client_is_foreign(c)) {
			op = op_new(c, OP_CANCEL, NULL, NULL);
			if (op == NULL)
				return;
			op->cancel_id = call_id;
			if (op_post(c, op) != 0)
				free(op);
			return;
		}
	}
	client_cancel_started(c, call_id);
}

ProtobufCInputStream *
protobuf_c_grpc2__client_invoke_foreign(const ProtobufCGrpc2__Target *t,
					unsigned index_and_flags,
					const ProtobufCMessage *input,
					ProtobufCClosure closure,
					void *closure_data)
{
	ProtobufCGrpc2Client *c = t->client;
	ProtobufCService *service = t->handle;
	int status = PROTOBUF_C_GRPC2_RESOURCE_EXHAUSTED;
	const char *why = "out of memory";
	unsigned index = index_and_flags & ~PROTOBUF_C_STREAMING_MASK;
	const ProtobufCMethodDescriptor *m = &service->descriptor->methods[index];
	ForeignSink *sink = NULL;
	ProtobufCGrpc2__Target failed = *t;
	Op *op = op_new(c, OP_CALL, m->input, input);

	if (op == NULL)
		goto fail;
	op->target = *t;
	op->index_and_flags = index_and_flags;
	op->closure = closure;
	op->closure_data = closure_data;
	if (index_and_flags & PROTOBUF_C_INPUT_STREAMING) {
		sink = calloc(1, sizeof(*sink));
		if (sink == NULL)
			goto fail;
		sink->base.send = foreign_sink_send;
		sink->base.input_descriptor = m->input;
		sink->client = c;
		op->sink = sink;
	}
	/* The ID is given out here, before the loop has the call: it is listed
	 * first, so that a cancellation finds it. */
	if (op->target.begin_call != NULL) {
		op->target.call_id = protobuf_c_grpc2__client_new_call_id(c);
		pthread_mutex_lock(&c->mu);
		op->queued_next = c->queued;
		op->queued_pprev = &c->queued;
		if (c->queued != NULL)
			c->queued->queued_pprev = &op->queued_next;
		c->queued = op;
		pthread_mutex_unlock(&c->mu);
		protobuf_c_grpc2__tell_begin(op->target.begin_call,
					     op->target.call_id,
					     op->target.begin_data);
	}
	if (op_post(c, op) != 0) {
		status = PROTOBUF_C_GRPC2_UNAVAILABLE;
		why = "the client is closing";
		pthread_mutex_lock(&c->mu);
		op_unqueue(op);
		pthread_mutex_unlock(&c->mu);
		failed = op->target;	/* begin_call is not to run again */
		goto fail;
	}
	return sink != NULL ? &sink->base : NULL;
fail:
	if (op != NULL) {
		free(op->data);
		free(op);
	}
	free(sink);
	/* the client is closing, or out of memory: reported here, on the
	 * calling thread, as the loop cannot be asked */
	protobuf_c_grpc2__fail_unstarted(&failed, NULL, NULL, m, closure,
					 closure_data, status, why);
	return NULL;
}

/* ------------------------------------------------------------------ */
/* the waiting call */

typedef struct {
	pthread_mutex_t mu;
	pthread_cond_t cond;
	bool done;
	ProtobufCGrpc2SyncCallResult result;
	ProtobufCGrpc2StatusFn status_fn;	/* the caller's own */
	void *status_data;
} SyncCall;

static void
sync_destroy(ProtobufCMessage *response)
{
	free(response);		/* one allocation, by the default allocator */
}

static void
sync_response(const ProtobufCMessage *msg, void *data)
{
	SyncCall *s = data;

	if (msg != NULL)
		s->result.response =
			protobuf_c_message_copy_contiguous(msg, NULL);
	if (s->result.response != NULL)
		s->result.destroy = sync_destroy;
}

/* used when there is no memory for a copy */
static const ProtobufCGrpc2CallStatus status_no_memory = {
	sizeof status_no_memory, PROTOBUF_C_GRPC2_RESOURCE_EXHAUSTED,
	"out of memory"
};

/* A result's own copy: the struct and its message in one allocation. */
static const ProtobufCGrpc2CallStatus *
status_new(ProtobufCGrpc2Status code, const char *message)
{
	size_t n = message != NULL ? strlen(message) + 1 : 0;
	ProtobufCGrpc2CallStatus *st = malloc(sizeof(*st) + n);

	if (st == NULL)
		return &status_no_memory;
	st->struct_size = sizeof(*st);
	st->code = code;
	st->message = NULL;
	if (message != NULL)
		st->message = memcpy(st + 1, message, n);
	return st;
}

static void
sync_status(const ProtobufCGrpc2CallStatus *status, void *data)
{
	SyncCall *s = data;
	ProtobufCGrpc2Status code = status->code;
	const char *message = status->message;

	if (s->status_fn != NULL)
		s->status_fn(status, s->status_data);
	if (code == PROTOBUF_C_GRPC2_OK && s->result.response == NULL) {
		code = PROTOBUF_C_GRPC2_INTERNAL;
		message = "no response";
	}
	s->result.status = status_new(code, message);
	if (s->result.status->code != PROTOBUF_C_GRPC2_OK &&
	    s->result.response != NULL) {
		sync_destroy(s->result.response);
		s->result.response = NULL;
		s->result.destroy = NULL;
	}
	pthread_mutex_lock(&s->mu);
	s->done = true;
	pthread_cond_signal(&s->cond);
	pthread_mutex_unlock(&s->mu);
	/* `s` is the waiting thread's, and may be gone now */
}

static ProtobufCGrpc2SyncCallResult
sync_refused(ProtobufCGrpc2Status code, const char *message)
{
	ProtobufCGrpc2SyncCallResult r;

	memset(&r, 0, sizeof r);
	r.status = status_new(code, message);
	return r;
}

ProtobufCGrpc2SyncCallResult
protobuf_c_grpc2_client_call_sync(ProtobufCService *service,
				  unsigned method_index,
				  const ProtobufCMessage *input)
{
	ProtobufCGrpc2__Target t;
	const ProtobufCMethodDescriptor *m;
	SyncCall s;

	if (protobuf_c_grpc2__resolve(service, &t) != 0)
		return sync_refused(PROTOBUF_C_GRPC2_INVALID_ARGUMENT,
				    "not a client service");
	if (method_index >= service->descriptor->n_methods)
		return sync_refused(PROTOBUF_C_GRPC2_INVALID_ARGUMENT,
				    "no such method");
	m = &service->descriptor->methods[method_index];
	if ((m->flags & PROTOBUF_C_STREAMING_MASK) != 0)
		return sync_refused(PROTOBUF_C_GRPC2_INVALID_ARGUMENT,
				    "a streaming method");
	if (input == NULL || input->descriptor != m->input)
		return sync_refused(PROTOBUF_C_GRPC2_INVALID_ARGUMENT,
				    "wrong request type");
	if (t.client == NULL || !protobuf_c_grpc2__client_is_foreign(t.client))
		return sync_refused(PROTOBUF_C_GRPC2_FAILED_PRECONDITION,
				    "needs a thread_safe client and a thread "
				    "other than its loop's");
	memset(&s, 0, sizeof s);
	if (pthread_mutex_init(&s.mu, NULL) != 0)
		return sync_refused(PROTOBUF_C_GRPC2_RESOURCE_EXHAUSTED, NULL);
	if (pthread_cond_init(&s.cond, NULL) != 0) {
		pthread_mutex_destroy(&s.mu);
		return sync_refused(PROTOBUF_C_GRPC2_RESOURCE_EXHAUSTED, NULL);
	}
	s.status_fn = t.status_fn;
	s.status_data = t.status_data;
	t.status_fn = sync_status;
	t.status_data = &s;
	protobuf_c_grpc2__invoke(&t, method_index, input, sync_response, &s);
	pthread_mutex_lock(&s.mu);
	while (!s.done)
		pthread_cond_wait(&s.cond, &s.mu);
	pthread_mutex_unlock(&s.mu);
	pthread_cond_destroy(&s.cond);
	pthread_mutex_destroy(&s.mu);
	return s.result;
}

void
protobuf_c_grpc2_sync_call_result_clear(ProtobufCGrpc2SyncCallResult *result)
{
	if (result->response != NULL && result->destroy != NULL)
		result->destroy(result->response);
	result->response = NULL;
	result->destroy = NULL;
	if (result->status != &status_no_memory)
		free((void *) result->status);
	result->status = NULL;
}
