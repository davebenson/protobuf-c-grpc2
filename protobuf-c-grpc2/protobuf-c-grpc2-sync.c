/*
 * Calls that wait, and clients whose loop is run by the threads that are
 * waiting (see protobuf-c-grpc2.h).
 *
 * A thread_safe client has a Waiter. A thread that waits for something under
 * its `mu` either drives the loop, if the client is a sync client and no other
 * thread is doing so, or sleeps on `cond`. Whatever changes what a thread may
 * be waiting for does so under `mu` and broadcasts.
 */
#include <pthread.h>
#include <stdbool.h>
#include <stdlib.h>
#include <string.h>

#include "protobuf-c-grpc2-internal.h"

struct ProtobufCGrpc2__Waiter {
	pthread_mutex_t mu;
	pthread_cond_t cond;
	size_t refs;			/* the client, and whoever waits */
	/* NULL unless a sync client's: then threads that wait run the loop */
	ProtobufCGrpc2IoSystem *io;
	ProtobufCGrpc2Client *client;
	bool driving;			/* some thread has the loop */
	size_t wanted;			/* threads that want it to themselves */
	bool gone;			/* the client has been freed */
};

ProtobufCGrpc2__Waiter *
protobuf_c_grpc2__waiter_new(ProtobufCGrpc2Client *client)
{
	ProtobufCGrpc2__Waiter *w = calloc(1, sizeof(*w));

	if (w == NULL)
		return NULL;
	if (pthread_mutex_init(&w->mu, NULL) != 0) {
		free(w);
		return NULL;
	}
	if (pthread_cond_init(&w->cond, NULL) != 0) {
		pthread_mutex_destroy(&w->mu);
		free(w);
		return NULL;
	}
	w->refs = 1;
	w->client = client;
	return w;
}

static void
waiter_ref(ProtobufCGrpc2__Waiter *w)
{
	pthread_mutex_lock(&w->mu);
	w->refs++;
	pthread_mutex_unlock(&w->mu);
}

static void
waiter_unref(ProtobufCGrpc2__Waiter *w)
{
	bool last;

	pthread_mutex_lock(&w->mu);
	last = --w->refs == 0;
	pthread_mutex_unlock(&w->mu);
	if (!last)
		return;
	pthread_cond_destroy(&w->cond);
	pthread_mutex_destroy(&w->mu);
	free(w);
}

/* The client is being freed: it drops its reference. */
void
protobuf_c_grpc2__waiter_gone(ProtobufCGrpc2__Waiter *w)
{
	pthread_mutex_lock(&w->mu);
	w->gone = true;
	pthread_cond_broadcast(&w->cond);
	pthread_mutex_unlock(&w->mu);
	waiter_unref(w);
}

/*
 * With `mu` held, wait for something to change: by running one iteration of
 * the loop, if that is up to us, or else by sleeping. The caller then looks
 * again at what it is waiting for.
 */
static void
waiter_step(ProtobufCGrpc2__Waiter *w)
{
	if (w->io == NULL || w->gone || w->driving || w->wanted > 0) {
		pthread_cond_wait(&w->cond, &w->mu);
		return;
	}
	w->driving = true;
	pthread_mutex_unlock(&w->mu);
	protobuf_c_grpc2__set_driving(w->client);
	w->io->run_once(w->io, -1);
	protobuf_c_grpc2__set_driving(NULL);
	pthread_mutex_lock(&w->mu);
	w->driving = false;
	pthread_cond_broadcast(&w->cond);
}

static void
nothing(void *data)
{
	(void) data;
}

/* Take the loop of a sync client, to call what only the loop thread may. */
static void
waiter_enter(ProtobufCGrpc2__Waiter *w)
{
	pthread_mutex_lock(&w->mu);
	w->wanted++;
	while (w->driving) {
		w->io->post(w->io, nothing, NULL);	/* end its wait */
		pthread_cond_wait(&w->cond, &w->mu);
	}
	w->wanted--;
	w->driving = true;
	pthread_mutex_unlock(&w->mu);
	protobuf_c_grpc2__set_driving(w->client);
}

static void
waiter_leave(ProtobufCGrpc2__Waiter *w)
{
	protobuf_c_grpc2__set_driving(NULL);
	pthread_mutex_lock(&w->mu);
	w->driving = false;
	pthread_cond_broadcast(&w->cond);
	pthread_mutex_unlock(&w->mu);
}

/* ------------------------------------------------------------------ */
/* sync clients */

/* so that the loop always has something to wait for */
#define IDLE_TIMER_MS (60 * 60 * 1000)

struct ProtobufCGrpc2SyncClient {
	ProtobufCGrpc2Client *client;
	ProtobufCGrpc2IoSystem *io;
	ProtobufCGrpc2__Waiter *waiter;
	void *idle_timer;
};

static void
idle_timeout(void *data)
{
	ProtobufCGrpc2SyncClient *s = data;

	s->io->timer_start(s->io, s->idle_timer, IDLE_TIMER_MS);
}

ProtobufCGrpc2SyncClient *
protobuf_c_grpc2_sync_client_new(const ProtobufCGrpc2ClientOptions *options)
{
	ProtobufCGrpc2ClientOptions o;
	ProtobufCGrpc2SyncClient *s;

	if (options == NULL ||
	    PROTOBUF_C_GRPC2__COPY_OPTIONS(&o, options) != 0)
		return NULL;
	/* a reference of our own, to run the loop while the client goes */
	if (o.io == NULL || o.io->run_once == NULL || o.io->post == NULL ||
	    o.io->ref == NULL || o.io->destroy == NULL)
		return NULL;
	s = calloc(1, sizeof(*s));
	if (s == NULL)
		return NULL;
	o.thread_safe = true;
	s->client = protobuf_c_grpc2_client_new(&o);
	if (s->client == NULL) {
		free(s);
		return NULL;
	}
	s->io = o.io;
	s->io->ref(s->io);
	s->waiter = protobuf_c_grpc2__client_waiter(s->client);
	s->waiter->io = s->io;
	protobuf_c_grpc2__client_set_sync(s->client);
	waiter_enter(s->waiter);
	s->idle_timer = s->io->timer_new(s->io, idle_timeout, s);
	if (s->idle_timer != NULL)
		s->io->timer_start(s->io, s->idle_timer, IDLE_TIMER_MS);
	waiter_leave(s->waiter);
	if (s->idle_timer == NULL) {
		protobuf_c_grpc2_sync_client_free(s);
		return NULL;
	}
	return s;
}

ProtobufCService *
protobuf_c_grpc2_sync_client_get_service(
	ProtobufCGrpc2SyncClient *s,
	const ProtobufCServiceDescriptor *descriptor)
{
	ProtobufCService *service;

	waiter_enter(s->waiter);
	service = protobuf_c_grpc2_client_get_service(s->client, descriptor);
	waiter_leave(s->waiter);
	return service;
}

void
protobuf_c_grpc2_sync_client_free(ProtobufCGrpc2SyncClient *s)
{
	ProtobufCGrpc2__Waiter *w;
	bool finalized = false;

	if (s == NULL)
		return;
	w = s->waiter;
	waiter_ref(w);
	waiter_enter(w);
	protobuf_c_grpc2__client_set_finalized_flag(s->client, &finalized);
	protobuf_c_grpc2_client_free(s->client);
	while (!finalized)
		s->io->run_once(s->io, 10);
	if (s->idle_timer != NULL)
		s->io->timer_free(s->io, s->idle_timer);
	s->io->run_once(s->io, 0);	/* what freeing put off */
	waiter_leave(w);
	s->io->destroy(s->io);
	waiter_unref(w);
	free(s);
}

/* ------------------------------------------------------------------ */
/* results */

static char out_of_memory[] = "out of memory";

static ProtobufCGrpc2SyncCallResult
result_error(ProtobufCErrorCode code, const char *message)
{
	ProtobufCGrpc2SyncCallResult r;

	memset(&r, 0, sizeof r);
	r.error.code = code;
	if (message != NULL) {
		size_t n = strlen(message) + 1;
		char *copy = malloc(n);

		r.error.message = copy != NULL ? memcpy(copy, message, n)
					       : out_of_memory;
	}
	return r;
}

void
protobuf_c_grpc2_sync_call_result_clear(ProtobufCGrpc2SyncCallResult *result)
{
	free(result->response);	/* one allocation, by the default allocator */
	if (result->error.message != out_of_memory)
		free((char *) result->error.message);
	memset(result, 0, sizeof *result);
}

/* ------------------------------------------------------------------ */
/* what every waiting call checks */

/* Find the client behind `service`, and that it is right to wait for it. */
static const char *
sync_resolve(ProtobufCService *service, unsigned method_index, unsigned flags,
	     ProtobufCGrpc2__Target *t, ProtobufCErrorCode *code)
{
	const ProtobufCMethodDescriptor *m;

	*code = PROTOBUF_C_ERROR_INVALID_ARGUMENT;
	if (protobuf_c_grpc2__resolve(service, t) != 0)
		return "not a client service";
	if (method_index >= service->descriptor->n_methods)
		return "no such method";
	m = &service->descriptor->methods[method_index];
	if (m->flags != flags)
		return "the method is of another kind";
	*code = PROTOBUF_C_ERROR_FAILED_PRECONDITION;
	if (t->client == NULL || !protobuf_c_grpc2__client_is_foreign(t->client))
		return "needs a sync client, or a thread_safe client and a "
		       "thread other than its loop's";
	return NULL;
}

/* ------------------------------------------------------------------ */
/* a unary call */

typedef struct {
	ProtobufCGrpc2__Waiter *waiter;
	bool done;			/* under the waiter's mu */
	ProtobufCGrpc2SyncCallResult result;
	ProtobufCGrpc2StatusFn status_fn;	/* the caller's own */
	void *status_data;
} Unary;

static void
unary_response(const ProtobufCMessage *msg, const ProtobufCError *error,
	       void *data)
{
	Unary *u = data;

	(void) error;		/* the status says the same */
	if (msg != NULL)
		u->result.response =
			protobuf_c_message_copy_contiguous(msg, NULL);
}

static void
unary_status(const ProtobufCGrpc2CallStatus *status, void *data)
{
	Unary *u = data;
	ProtobufCMessage *response = u->result.response;
	ProtobufCErrorCode code = status->code;
	const char *message = status->message;

	if (u->status_fn != NULL)
		u->status_fn(status, u->status_data);
	if (code == PROTOBUF_C_ERROR_OK && response == NULL) {
		code = PROTOBUF_C_ERROR_RESOURCE_EXHAUSTED;
		message = out_of_memory;
	}
	if (code == PROTOBUF_C_ERROR_OK) {
		u->result.error.code = code;
	} else {
		free(response);
		u->result = result_error(code, message);
	}
	pthread_mutex_lock(&u->waiter->mu);
	u->done = true;
	pthread_cond_broadcast(&u->waiter->cond);
	pthread_mutex_unlock(&u->waiter->mu);
	/* `u` is the waiting thread's, and may be gone now */
}

ProtobufCGrpc2SyncCallResult
protobuf_c_grpc2_sync_call(ProtobufCService *service, unsigned method_index,
			   const ProtobufCMessage *input)
{
	ProtobufCGrpc2__Target t;
	ProtobufCErrorCode code;
	const char *why;
	ProtobufCInvokeData data;
	Unary u;

	why = sync_resolve(service, method_index, 0, &t, &code);
	if (why != NULL)
		return result_error(code, why);
	if (input == NULL || input->descriptor !=
	    service->descriptor->methods[method_index].input)
		return result_error(PROTOBUF_C_ERROR_INVALID_ARGUMENT,
				    "wrong request type");
	memset(&u, 0, sizeof u);
	u.waiter = protobuf_c_grpc2__client_waiter(t.client);
	waiter_ref(u.waiter);
	u.status_fn = t.status_fn;
	u.status_data = t.status_data;
	t.status_fn = unary_status;
	t.status_data = &u;
	memset(&data, 0, sizeof data);
	data.struct_size = sizeof data;
	data.method_index = method_index;
	data.input = input;
	data.closure = unary_response;
	data.closure_data = &u;
	protobuf_c_grpc2__invoke(&t, &data);
	pthread_mutex_lock(&u.waiter->mu);
	while (!u.done)
		waiter_step(u.waiter);
	pthread_mutex_unlock(&u.waiter->mu);
	waiter_unref(u.waiter);
	return u.result;
}
