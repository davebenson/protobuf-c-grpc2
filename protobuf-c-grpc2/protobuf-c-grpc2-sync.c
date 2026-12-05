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
	bool kicked;			/* a wake-up of the loop is posted */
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

static void
nothing(void *data)
{
	(void) data;
}

/*
 * With `mu` held: something that a thread may be waiting for has changed.
 * Sleeping threads are woken; and so is the loop, since the change may have
 * come from a timer or a posted function, after which the thread running it
 * would otherwise go on to wait for I/O.
 */
static void
waiter_changed(ProtobufCGrpc2__Waiter *w)
{
	pthread_cond_broadcast(&w->cond);
	if (w->io != NULL && w->driving && !w->gone && !w->kicked) {
		w->kicked = true;
		if (w->io->post(w->io, nothing, NULL) != 0)
			w->kicked = false;
	}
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
	w->kicked = false;	/* one posted before ends this wait */
	pthread_mutex_unlock(&w->mu);
	protobuf_c_grpc2__set_driving(w->client);
	w->io->run_once(w->io, -1);
	protobuf_c_grpc2__set_driving(NULL);
	pthread_mutex_lock(&w->mu);
	w->driving = false;
	pthread_cond_broadcast(&w->cond);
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
	waiter_changed(u->waiter);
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

/* how much of a stream of requests to queue before waiting for it to go */
#define SEND_AHEAD ((size_t) 64 * 1024)

typedef struct Pending Pending;
struct Pending {
	Pending *next;
	ProtobufCMessage *message;
};

/*
 * A streaming call.
 *
 * A stream of responses is written by the loop, into a queue that the caller
 * reads through a pull stream.
 *
 * A stream of requests is the caller's pull stream, `requests`, which the
 * library reads only on the caller's thread, writing what it gets to `up`, a
 * stream of the call's. The caller's thread alone touches those two pointers.
 *
 * All but the first few members are under the waiter's mu.
 */
typedef struct {
	ProtobufCGrpc2__Waiter *waiter;
	ProtobufCGrpc2Client *client;	/* not to be used once `finished` */
	size_t max_pending;
	ProtobufCGrpc2BeginCallFn begin_fn;	/* the caller's own */
	void *begin_data;
	ProtobufCGrpc2StatusFn status_fn;
	void *status_data;
	ProtobufCPullStream *requests;	/* NULL once closed */
	ProtobufCPushStream *up;	/* NULL once finished */
	unsigned refs;

	int64_t call_id;
	bool finished;			/* the outcome is in: */
	ProtobufCErrorCode code;
	char *text;
	ProtobufCErrorCode failed;	/* or this went wrong here first */
	const char *failed_text;
	char *failed_copy;

	/* the responses */
	Pending *first, *last;
	size_t n_pending;
	bool paused;			/* the producer has been told so */
	bool closed;			/* nobody will read any more */
	ProtobufCMessage *response;	/* of a call with one */

	/* the requests */
	bool over;			/* the call wants no more */
	bool blocked;			/* get_message() said so */
	bool ready;			/* ready() since then */
	bool draining;			/* waiting for what is queued to go */
	size_t unsent;			/* the caller's thread's */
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
	free(s->failed_copy);
	free(s->response);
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
	Stream *s = push->consumer_data;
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
		s->failed_text = out_of_memory;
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
	waiter_changed(s->waiter);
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
	waiter_changed(s->waiter);
	pthread_mutex_unlock(&s->waiter->mu);
}

static void
queue_end(ProtobufCPushStream *push)
{
	queue_finish(push->consumer_data, PROTOBUF_C_ERROR_OK, NULL);
}

static void
queue_error(ProtobufCPushStream *push, const ProtobufCError *error)
{
	queue_finish(push->consumer_data, error->code, error->message);
}

static void
queue_destroy(ProtobufCPushStream *push)
{
	stream_unref(push->consumer_data);
}

/* ---- the requests ---- */

/* The cancel() of `up`: the call wants no more of them. */
static void
up_cancel(ProtobufCPushStream *up)
{
	Stream *s = up->producer_data;

	pthread_mutex_lock(&s->waiter->mu);
	s->over = true;
	waiter_changed(s->waiter);
	pthread_mutex_unlock(&s->waiter->mu);
}

/* The ready() of the caller's stream, from any thread. */
static void
requests_ready(ProtobufCPullStream *requests)
{
	Stream *s = requests->consumer_data;
	ProtobufCGrpc2__Waiter *w = s->waiter;

	pthread_mutex_lock(&w->mu);
	s->ready = true;
	waiter_changed(w);
	pthread_mutex_unlock(&w->mu);
}

static void
requests_drained(void *data)
{
	Stream *s = data;

	pthread_mutex_lock(&s->waiter->mu);
	s->draining = false;
	waiter_changed(s->waiter);
	pthread_mutex_unlock(&s->waiter->mu);
	stream_unref(s);
}

/* Finish `up` (with end() only if all was sent), and close the caller's. */
static void
requests_close(Stream *s, bool complete)
{
	static const ProtobufCError cancelled = {
		PROTOBUF_C_ERROR_CANCELLED, "cancelled"
	};

	if (s->up != NULL) {
		if (complete)
			protobuf_c_push_stream_end(s->up);
		else
			protobuf_c_push_stream_error(s->up, &cancelled);
		s->up = NULL;
	}
	if (s->requests != NULL) {
		ProtobufCPullStream *requests = s->requests;

		s->requests = NULL;
		protobuf_c_pull_stream_close(requests);
	}
}

/* Something is wrong on this side: the call is cancelled, and says this. */
static void
requests_fail(Stream *s, ProtobufCErrorCode code, const char *message)
{
	pthread_mutex_lock(&s->waiter->mu);
	s->failed_copy = message != NULL ? strdup(message) : NULL;
	s->failed_text = s->failed_copy;
	s->failed = code != PROTOBUF_C_ERROR_OK ? code
						: PROTOBUF_C_ERROR_UNKNOWN;
	pthread_mutex_unlock(&s->waiter->mu);
	requests_close(s, false);
}

/* Take one request, if there is one and room for it, and send it. */
static void
requests_take(Stream *s)
{
	ProtobufCMessage *m;
	ProtobufCError error;
	size_t size;
	bool sent;

	switch (protobuf_c_pull_stream_get_message(s->requests, &m, &error)) {
	case PROTOBUF_C_PULL_MESSAGE:
		size = protobuf_c_message_get_packed_size(m);
		sent = protobuf_c_push_stream_message(s->up, m);
		protobuf_c_pull_stream_free_message(s->requests, m);
		if (!sent) {
			requests_fail(s, PROTOBUF_C_ERROR_INVALID_ARGUMENT,
				      "wrong request type");
			return;
		}
		s->unsent += size + 5;
		if (s->unsent < SEND_AHEAD)
			return;
		s->unsent = 0;
		pthread_mutex_lock(&s->waiter->mu);
		s->draining = true;
		s->refs++;
		pthread_mutex_unlock(&s->waiter->mu);
		if (protobuf_c_grpc2__client_on_drained(
			    s->client, s->call_id, requests_drained, s) != 0)
			requests_drained(s);
		return;
	case PROTOBUF_C_PULL_BLOCKED:
		pthread_mutex_lock(&s->waiter->mu);
		s->blocked = true;
		pthread_mutex_unlock(&s->waiter->mu);
		return;
	case PROTOBUF_C_PULL_END:
		requests_close(s, true);
		return;
	case PROTOBUF_C_PULL_ERROR:
		requests_fail(s, error.code, error.message);
		return;
	}
}

/*
 * With mu held (and held again on return): move the requests along, if there
 * is anything to do about them now, which the result says.
 */
static bool
requests_pump(Stream *s)
{
	bool over;

	if (s->requests == NULL)
		return false;
	over = s->over || s->finished;
	if (!over && (s->draining || (s->blocked && !s->ready)))
		return false;
	s->blocked = false;
	s->ready = false;	/* a ready() from here on counts */
	pthread_mutex_unlock(&s->waiter->mu);
	if (over)
		requests_close(s, false);
	else
		requests_take(s);
	pthread_mutex_lock(&s->waiter->mu);
	return true;
}

/* ---- the caller's side of the responses ---- */

static ProtobufCPullResult
pull_get_message(ProtobufCPullStream *pull, ProtobufCMessage **message_out,
		 ProtobufCError *error_out)
{
	Stream *s = pull->producer_data;
	ProtobufCPullResult result;

	pthread_mutex_lock(&s->waiter->mu);
	/* one request each time, so that a flood of responses cannot keep
	 * them from being sent */
	requests_pump(s);
	for (;;) {
		if (s->first != NULL && s->failed == PROTOBUF_C_ERROR_OK) {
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
		if (s->finished && s->requests == NULL) {
			if (s->failed != PROTOBUF_C_ERROR_OK) {
				error_out->code = s->failed;
				error_out->message = s->failed_text;
			} else {
				error_out->code = s->code;
				error_out->message = s->text;
			}
			result = error_out->code == PROTOBUF_C_ERROR_OK
				? PROTOBUF_C_PULL_END : PROTOBUF_C_PULL_ERROR;
			break;
		}
		if (requests_pump(s))
			continue;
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
	Stream *s = pull->producer_data;
	bool cancel;
	int64_t id;

	pthread_mutex_lock(&s->waiter->mu);
	s->closed = true;
	stream_drop_pending(s);
	cancel = !s->finished;
	id = s->call_id;
	pthread_mutex_unlock(&s->waiter->mu);
	if (cancel)
		protobuf_c_grpc2_client_cancel(s->client, id);
	requests_close(s, false);
	if (cancel)
		waiter_flush(s->waiter);
	stream_unref(s);
}

/* A Stream with one reference, the caller's. NULL if out of memory. */
static Stream *
stream_new(ProtobufCGrpc2__Waiter *waiter)
{
	Stream *s = calloc(1, sizeof(*s));

	if (s == NULL)
		return NULL;
	s->waiter = waiter;
	waiter_ref(waiter);
	s->refs = 1;
	return s;
}

/* The pull stream by which the caller reads `s`; closing it drops a
 * reference. NULL if out of memory. */
static ProtobufCPullStream *
stream_pull(Stream *s, const ProtobufCMessageDescriptor *output)
{
	ProtobufCPullStream *pull = protobuf_c_pull_stream_alloc(output, NULL);

	if (pull == NULL)
		return NULL;
	pull->get_message = pull_get_message;
	pull->free_message = pull_free_message;
	pull->producer_data = s;
	pull->producer_destroy = pull_destroy;
	return pull;
}

/* A stream that has nothing to say but why. */
static ProtobufCPullStream *
stream_refused(const ProtobufCMessageDescriptor *output,
	       ProtobufCErrorCode code, const char *message)
{
	ProtobufCGrpc2__Waiter *waiter = protobuf_c_grpc2__waiter_new(NULL);
	ProtobufCPullStream *pull = NULL;
	Stream *s;

	if (waiter == NULL)
		return NULL;
	s = stream_new(waiter);
	waiter_unref(waiter);
	if (s == NULL)
		return NULL;
	pull = stream_pull(s, output);
	if (pull == NULL) {
		stream_unref(s);
		return NULL;
	}
	queue_finish(s, code, message);
	return pull;
}

/*
 * A Stream for a call of `m` that `t` describes: `t` is made to tell us the
 * call's ID, and, for a method with a stream of requests, `data` gets one to
 * be fed from `requests`. NULL if out of memory.
 */
static Stream *
stream_start(ProtobufCGrpc2__Target *t, const ProtobufCMethodDescriptor *m,
	     ProtobufCInvokeData *data, ProtobufCPullStream *requests)
{
	ProtobufCPushStream *up = NULL;
	Stream *s;

	if (requests != NULL) {
		up = protobuf_c_push_stream_alloc(m->input, NULL);
		if (up == NULL)
			return NULL;
	}
	s = stream_new(protobuf_c_grpc2__client_waiter(t->client));
	if (s == NULL) {
		if (up != NULL)
			protobuf_c_push_stream_free(up);
		return NULL;
	}
	s->client = t->client;
	s->max_pending = protobuf_c_grpc2__client_max_pending(t->client);
	s->begin_fn = t->begin_call;
	s->begin_data = t->begin_data;
	t->begin_call = stream_begin;
	t->begin_data = s;
	if (up != NULL) {
		up->cancel = up_cancel;
		up->producer_data = s;
		s->up = up;
		s->requests = requests;
		requests->ready = requests_ready;
		requests->consumer_data = s;
		data->requests = up;
	}
	return s;
}

/* A stream of responses for `s`: the caller's end, and the call's in `data`.
 * NULL if out of memory, and then nothing has changed. */
static ProtobufCPullStream *
stream_responses(Stream *s, const ProtobufCMethodDescriptor *m,
		 ProtobufCInvokeData *data)
{
	ProtobufCPushStream *push = protobuf_c_push_stream_alloc(m->output,
								 NULL);
	ProtobufCPullStream *pull = push != NULL
		? stream_pull(s, m->output) : NULL;

	if (pull == NULL) {
		if (push != NULL)
			protobuf_c_push_stream_free(push);
		return NULL;
	}
	s->refs++;			/* the push stream's */
	push->message = queue_message;
	push->end = queue_end;
	push->error = queue_error;
	push->consumer_data = s;
	push->consumer_destroy = queue_destroy;
	data->responses = push;
	return pull;
}

/* A stream_start() whose call is not to be made after all. */
static void
stream_abandon(Stream *s)
{
	if (s->up != NULL) {
		protobuf_c_push_stream_free(s->up);
		s->up = NULL;
	}
	requests_close(s, false);
	stream_unref(s);
}

/*
 * A call with a stream of responses: with `input`, or with `requests`, which is
 * closed whatever happens.
 */
static ProtobufCPullStream *
call_for_stream(ProtobufCService *service, unsigned method_index,
		unsigned flags, const ProtobufCMessage *input,
		ProtobufCPullStream *requests)
{
	ProtobufCGrpc2__Target t;
	const ProtobufCMethodDescriptor *m = NULL;
	ProtobufCErrorCode code;
	ProtobufCInvokeData data;
	ProtobufCPullStream *pull;
	Stream *s;
	const char *why;

	why = sync_resolve(service, method_index, flags, &t, &code);
	if (service != NULL && method_index < service->descriptor->n_methods)
		m = &service->descriptor->methods[method_index];
	if (why == NULL &&
	    ((flags & PROTOBUF_C_METHOD_INPUT_STREAMING)
	     ? requests == NULL || requests->descriptor != m->input
	     : input == NULL || input->descriptor != m->input)) {
		code = PROTOBUF_C_ERROR_INVALID_ARGUMENT;
		why = "wrong request type";
	}
	if (why != NULL) {
		if (requests != NULL)
			protobuf_c_pull_stream_close(requests);
		return stream_refused(m != NULL ? m->output : NULL, code, why);
	}
	memset(&data, 0, sizeof data);
	data.struct_size = sizeof data;
	data.method_index = method_index;
	data.input = input;
	s = stream_start(&t, m, &data, requests);
	if (s == NULL) {
		if (requests != NULL)
			protobuf_c_pull_stream_close(requests);
		return NULL;
	}
	pull = stream_responses(s, m, &data);
	if (pull == NULL) {
		stream_abandon(s);
		return NULL;
	}
	protobuf_c_grpc2__invoke(&t, &data);
	return pull;
}

ProtobufCPullStream *
protobuf_c_grpc2_sync_call_streaming_output(ProtobufCService *service,
					    unsigned method_index,
					    const ProtobufCMessage *input)
{
	return call_for_stream(service, method_index,
			       PROTOBUF_C_METHOD_OUTPUT_STREAMING, input, NULL);
}

ProtobufCPullStream *
protobuf_c_grpc2_sync_call_streaming(ProtobufCService *service,
				     unsigned method_index,
				     ProtobufCPullStream *requests)
{
	return call_for_stream(service, method_index,
			       PROTOBUF_C_METHOD_INPUT_STREAMING |
				       PROTOBUF_C_METHOD_OUTPUT_STREAMING,
			       NULL, requests);
}

/* ---- a stream of requests and one response ---- */

static void
upload_response(const ProtobufCMessage *msg, const ProtobufCError *error,
		void *data)
{
	Stream *s = data;

	(void) error;		/* the status says the same */
	if (msg != NULL)
		s->response = protobuf_c_message_copy_contiguous(msg, NULL);
}

static void
upload_status(const ProtobufCGrpc2CallStatus *status, void *data)
{
	Stream *s = data;

	if (s->status_fn != NULL)
		s->status_fn(status, s->status_data);
	if (status->code == PROTOBUF_C_ERROR_OK && s->response == NULL)
		queue_finish(s, PROTOBUF_C_ERROR_RESOURCE_EXHAUSTED,
			     out_of_memory);
	else
		queue_finish(s, status->code, status->message);
}

ProtobufCGrpc2SyncCallResult
protobuf_c_grpc2_sync_call_streaming_input(ProtobufCService *service,
					   unsigned method_index,
					   ProtobufCPullStream *requests)
{
	ProtobufCGrpc2__Target t;
	const ProtobufCMethodDescriptor *m;
	ProtobufCErrorCode code;
	ProtobufCInvokeData data;
	ProtobufCGrpc2SyncCallResult result;
	const char *why;
	Stream *s;

	why = sync_resolve(service, method_index,
			   PROTOBUF_C_METHOD_INPUT_STREAMING, &t, &code);
	if (why == NULL && (requests == NULL || requests->descriptor !=
			    service->descriptor->methods[method_index].input)) {
		code = PROTOBUF_C_ERROR_INVALID_ARGUMENT;
		why = "wrong request type";
	}
	if (why != NULL) {
		if (requests != NULL)
			protobuf_c_pull_stream_close(requests);
		return result_error(code, why);
	}
	m = &service->descriptor->methods[method_index];
	memset(&data, 0, sizeof data);
	data.struct_size = sizeof data;
	data.method_index = method_index;
	s = stream_start(&t, m, &data, requests);
	if (s == NULL) {
		protobuf_c_pull_stream_close(requests);
		return result_error(PROTOBUF_C_ERROR_RESOURCE_EXHAUSTED,
				    out_of_memory);
	}
	s->status_fn = t.status_fn;
	s->status_data = t.status_data;
	t.status_fn = upload_status;
	t.status_data = s;
	data.closure = upload_response;
	data.closure_data = s;
	protobuf_c_grpc2__invoke(&t, &data);

	pthread_mutex_lock(&s->waiter->mu);
	while (!s->finished || s->requests != NULL)
		if (!requests_pump(s))
			waiter_step(s->waiter);
	pthread_mutex_unlock(&s->waiter->mu);

	if (s->failed != PROTOBUF_C_ERROR_OK) {
		result = result_error(s->failed, s->failed_text);
	} else if (s->code != PROTOBUF_C_ERROR_OK) {
		result = result_error(s->code, s->text);
	} else {
		memset(&result, 0, sizeof result);
		result.response = s->response;
		s->response = NULL;
	}
	stream_unref(s);
	return result;
}
