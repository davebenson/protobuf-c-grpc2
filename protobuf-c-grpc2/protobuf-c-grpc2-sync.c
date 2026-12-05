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

/* Do what has been queued, such as a cancellation, if nobody else will. */
static void
waiter_flush(ProtobufCGrpc2__Waiter *w)
{
	int i;

	pthread_mutex_lock(&w->mu);
	if (w->io == NULL || w->gone || w->driving || w->wanted > 0) {
		pthread_mutex_unlock(&w->mu);
		return;
	}
	w->driving = true;
	pthread_mutex_unlock(&w->mu);
	protobuf_c_grpc2__set_driving(w->client);
	for (i = 0; i < 3; i++)		/* post, then what that timed */
		w->io->run_once(w->io, 0);
	protobuf_c_grpc2__set_driving(NULL);
	pthread_mutex_lock(&w->mu);
	w->driving = false;
	pthread_cond_broadcast(&w->cond);
	pthread_mutex_unlock(&w->mu);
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

/* ------------------------------------------------------------------ */
/* streaming calls */

typedef struct Pending Pending;
struct Pending {
	Pending *next;
	ProtobufCMessage *message;
};

/*
 * A call with a stream of responses: the loop writes `push stream` into a
 * queue, which the caller reads through a pull stream. Each of those holds a
 * reference. All but the first few members are under the waiter's mu.
 */
typedef struct {
	ProtobufCGrpc2__Waiter *waiter;
	ProtobufCGrpc2Client *client;	/* not to be used once `finished` */
	size_t max_pending;
	ProtobufCGrpc2BeginCallFn begin_fn;	/* the caller's own */
	void *begin_data;
	unsigned refs;

	int64_t call_id;
	Pending *first, *last;
	size_t n_pending;
	bool paused;			/* the writer has been told so */
	bool closed;			/* nobody will read any more */
	bool finished;			/* the outcome is in: */
	ProtobufCErrorCode code;
	char *text;
	ProtobufCErrorCode failed;	/* or this went wrong here first */
} Stream;

static void
stream_unref(Stream *s)
{
	ProtobufCGrpc2__Waiter *w = s->waiter;
	bool last;

	pthread_mutex_lock(&w->mu);
	last = --s->refs == 0;
	pthread_mutex_unlock(&w->mu);
	if (!last)
		return;
	free(s->text);
	free(s);
	waiter_unref(w);
}

/* with mu held */
static void
stream_drop_pending(Stream *s)
{
	while (s->first != NULL) {
		Pending *p = s->first;

		s->first = p->next;
		free(p->message);
		free(p);
	}
	s->last = NULL;
	s->n_pending = 0;
}

static void
stream_begin(const ProtobufCGrpc2BeginCallInfo *info, void *data)
{
	Stream *s = data;

	pthread_mutex_lock(&s->waiter->mu);
	s->call_id = info->call_id;
	pthread_mutex_unlock(&s->waiter->mu);
	if (s->begin_fn != NULL)
		s->begin_fn(info, s->begin_data);
}

/* ---- the loop's side ---- */

static void
queue_message(ProtobufCPushStream *push, const ProtobufCMessage *message)
{
	Stream *s = push->reader_data;
	Pending *p = malloc(sizeof(*p));
	bool pause = false, fail = false;
	int64_t id;

	if (p != NULL) {
		p->next = NULL;
		p->message = protobuf_c_message_copy_contiguous(message, NULL);
	}
	pthread_mutex_lock(&s->waiter->mu);
	id = s->call_id;
	if (s->closed || s->failed != PROTOBUF_C_ERROR_OK) {
		if (p != NULL) {
			free(p->message);
			free(p);
		}
	} else if (p == NULL || p->message == NULL) {
		/* a response left out would look like a whole answer */
		free(p);
		s->failed = PROTOBUF_C_ERROR_RESOURCE_EXHAUSTED;
		fail = true;
	} else {
		if (s->last != NULL)
			s->last->next = p;
		else
			s->first = p;
		s->last = p;
		if (++s->n_pending >= s->max_pending && !s->paused)
			pause = s->paused = true;
	}
	pthread_cond_broadcast(&s->waiter->cond);
	pthread_mutex_unlock(&s->waiter->mu);
	if (pause)
		protobuf_c_push_stream_pause(push, 1);
	if (fail)
		protobuf_c_grpc2_client_cancel(s->client, id);
}

static void
queue_finish(Stream *s, ProtobufCErrorCode code, const char *message)
{
	char *text = message != NULL ? strdup(message) : NULL;

	pthread_mutex_lock(&s->waiter->mu);
	s->finished = true;
	s->code = code;
	s->text = text;
	pthread_cond_broadcast(&s->waiter->cond);
	pthread_mutex_unlock(&s->waiter->mu);
}

static void
queue_end(ProtobufCPushStream *push)
{
	queue_finish(push->reader_data, PROTOBUF_C_ERROR_OK, NULL);
}

static void
queue_error(ProtobufCPushStream *push, const ProtobufCError *error)
{
	queue_finish(push->reader_data, error->code, error->message);
}

static void
queue_destroy(ProtobufCPushStream *push)
{
	stream_unref(push->reader_data);
}

/* ---- the caller's side ---- */

static ProtobufCPullResult
pull_get_message(ProtobufCPullStream *pull, ProtobufCMessage **message_out,
		 ProtobufCError *error_out)
{
	Stream *s = pull->writer_data;
	ProtobufCPullResult result;

	pthread_mutex_lock(&s->waiter->mu);
	for (;;) {
		if (s->failed != PROTOBUF_C_ERROR_OK) {
			error_out->code = s->failed;
			error_out->message = NULL;
			result = PROTOBUF_C_PULL_ERROR;
			break;
		}
		if (s->first != NULL) {
			Pending *p = s->first;
			bool resume = false;
			int64_t id = s->call_id;

			s->first = p->next;
			if (s->first == NULL)
				s->last = NULL;
			if (--s->n_pending <= s->max_pending / 2 && s->paused) {
				s->paused = false;
				resume = !s->finished;
			}
			pthread_mutex_unlock(&s->waiter->mu);
			if (resume)
				protobuf_c_grpc2__client_set_paused(s->client,
								    id, false);
			*message_out = p->message;
			free(p);
			return PROTOBUF_C_PULL_MESSAGE;
		}
		if (s->finished) {
			error_out->code = s->code;
			error_out->message = s->text;
			result = s->code == PROTOBUF_C_ERROR_OK
				? PROTOBUF_C_PULL_END : PROTOBUF_C_PULL_ERROR;
			break;
		}
		if (!protobuf_c_grpc2__client_is_foreign(s->client)) {
			/* waiting here would be waiting for ourselves */
			error_out->code = PROTOBUF_C_ERROR_FAILED_PRECONDITION;
			error_out->message = "cannot wait on the loop thread";
			result = PROTOBUF_C_PULL_ERROR;
			break;
		}
		waiter_step(s->waiter);
	}
	pthread_mutex_unlock(&s->waiter->mu);
	return result;
}

static void
pull_free_message(ProtobufCPullStream *pull, ProtobufCMessage *message)
{
	(void) pull;
	free(message);
}

/* The caller closes the stream. */
static void
pull_destroy(ProtobufCPullStream *pull)
{
	Stream *s = pull->writer_data;
	bool cancel;
	int64_t id;

	pthread_mutex_lock(&s->waiter->mu);
	s->closed = true;
	stream_drop_pending(s);
	cancel = !s->finished;
	id = s->call_id;
	pthread_mutex_unlock(&s->waiter->mu);
	if (cancel) {
		protobuf_c_grpc2_client_cancel(s->client, id);
		waiter_flush(s->waiter);
	}
	stream_unref(s);
}

/*
 * The pull stream of a streaming call, and its Stream, which has a reference
 * for it only. NULL if out of memory.
 */
static ProtobufCPullStream *
stream_new(ProtobufCGrpc2__Waiter *waiter,
	   const ProtobufCMessageDescriptor *output, Stream **stream_out)
{
	ProtobufCPullStream *pull = protobuf_c_pull_stream_alloc(output, NULL);
	Stream *s = calloc(1, sizeof(*s));

	if (pull == NULL || s == NULL) {
		if (pull != NULL)
			protobuf_c_pull_stream_free(pull);
		free(s);
		return NULL;
	}
	s->waiter = waiter;
	waiter_ref(waiter);
	s->refs = 1;
	pull->get_message = pull_get_message;
	pull->free_message = pull_free_message;
	pull->writer_data = s;
	pull->writer_destroy = pull_destroy;
	*stream_out = s;
	return pull;
}

/* A stream that has nothing to say but why. */
static ProtobufCPullStream *
stream_refused(const ProtobufCMessageDescriptor *output,
	       ProtobufCErrorCode code, const char *message)
{
	ProtobufCGrpc2__Waiter *waiter = protobuf_c_grpc2__waiter_new(NULL);
	ProtobufCPullStream *pull;
	Stream *s;

	if (waiter == NULL)
		return NULL;
	pull = stream_new(waiter, output, &s);
	waiter_unref(waiter);
	if (pull == NULL)
		return NULL;
	queue_finish(s, code, message);
	return pull;
}

/*
 * Set up a call with a stream of responses: its two streams, `data->responses`
 * for the call and the one returned for the caller, with `t` made to tell us
 * the call's ID.
 */
static ProtobufCPullStream *
stream_start(ProtobufCGrpc2__Target *t, const ProtobufCMethodDescriptor *m,
	     ProtobufCInvokeData *data, Stream **stream_out)
{
	ProtobufCPushStream *push =
		protobuf_c_push_stream_alloc(m->output, NULL);
	ProtobufCPullStream *pull = NULL;
	Stream *s;

	if (push != NULL)
		pull = stream_new(protobuf_c_grpc2__client_waiter(t->client),
				  m->output, &s);
	if (pull == NULL) {
		if (push != NULL)
			protobuf_c_push_stream_free(push);
		return NULL;
	}
	s->client = t->client;
	s->max_pending = protobuf_c_grpc2__client_max_pending(t->client);
	s->refs++;			/* the push stream's */
	push->message = queue_message;
	push->end = queue_end;
	push->error = queue_error;
	push->reader_data = s;
	push->reader_destroy = queue_destroy;
	data->responses = push;
	s->begin_fn = t->begin_call;
	s->begin_data = t->begin_data;
	t->begin_call = stream_begin;
	t->begin_data = s;
	*stream_out = s;
	return pull;
}

ProtobufCPullStream *
protobuf_c_grpc2_sync_call_streaming_output(ProtobufCService *service,
					    unsigned method_index,
					    const ProtobufCMessage *input)
{
	ProtobufCGrpc2__Target t;
	const ProtobufCMethodDescriptor *m = NULL;
	ProtobufCErrorCode code;
	ProtobufCInvokeData data;
	ProtobufCPullStream *pull;
	Stream *s;
	const char *why;

	why = sync_resolve(service, method_index,
			   PROTOBUF_C_METHOD_OUTPUT_STREAMING, &t, &code);
	if (service != NULL && method_index < service->descriptor->n_methods)
		m = &service->descriptor->methods[method_index];
	if (why == NULL && (input == NULL || input->descriptor != m->input)) {
		code = PROTOBUF_C_ERROR_INVALID_ARGUMENT;
		why = "wrong request type";
	}
	if (why != NULL)
		return stream_refused(m != NULL ? m->output : NULL, code, why);
	memset(&data, 0, sizeof data);
	data.struct_size = sizeof data;
	data.method_index = method_index;
	data.input = input;
	pull = stream_start(&t, m, &data, &s);
	if (pull != NULL)
		protobuf_c_grpc2__invoke(&t, &data);
	return pull;
}
