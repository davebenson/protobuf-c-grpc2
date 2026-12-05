/*
 * ProtobufCGrpc2ClientCaller and protobuf_c_grpc2_client_call_sync(): the
 * loop and the server run in the main thread, and a worker thread makes the
 * waiting calls. A status callback must run exactly once for every call, on
 * the loop thread, after the last invocation of the response closure.
 */
#include "t/test-assert.h"
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "protobuf-c-grpc2/protobuf-c-grpc2.h"
#include "greeter.pb-c.h"
#include "free-port.h"
#include "loop-backend.h"
#include "stream-helpers.h"

enum { M_SAY_HELLO, M_SAY_HELLO_MANY, M_COLLECT };

static pthread_t main_thread;
static TestLoop *loop;
static Example__Greeter_Service greeter;
static ProtobufCGrpc2Server *server;
static ProtobufCGrpc2Client *client, *dead_client, *plain_client;
static ProtobufCGrpc2IoSystem *timer_io;
static void *tick_timer, *free_timer, *watchdog;
static ProtobufCService *svc, *dead_svc, *plain_svc;
static atomic_int worker_done;

/* ---- the service ---- */

/* calls of "park" are answered only at the end */
#define MAX_PARKED 8
static struct {
	Example__HelloReply_Closure cl;
	void *d;
} parked[MAX_PARKED];
static int n_parked;

static void
greeter_say_hello(Example__Greeter_Service *s, const Example__HelloRequest *req,
		  Example__HelloReply_Closure cl, void *d)
{
	Example__HelloReply reply = EXAMPLE__HELLO_REPLY__INIT;
	char text[128];
	(void) s;

	if (strncmp(req->name, "park", 4) == 0) {
		test_assert(n_parked < MAX_PARKED);
		parked[n_parked].cl = cl;
		parked[n_parked++].d = d;
		/* the client goes while a thread is waiting for this one */
		if (strcmp(req->name, "park-free") == 0)
			timer_io->timer_start(timer_io, free_timer, 10);
		return;
	}
	if (strcmp(req->name, "none") == 0) {
		cl(NULL, NULL, d);		/* no response: an error */
		return;
	}
	snprintf(text, sizeof text, "Hello, %s!", req->name);
	reply.message = text;
	cl(&reply, NULL, d);
}

static void
greeter_say_hello_many(Example__Greeter_Service *s,
		       const Example__HelloRequest *req,
		       ProtobufCPushStream *responses)
{
	int i;
	(void) s;
	for (i = 0; i < req->count; i++) {
		Example__HelloReply reply = EXAMPLE__HELLO_REPLY__INIT;

		reply.message = "again";
		protobuf_c_push_stream_message(responses, &reply.base);
	}
	protobuf_c_push_stream_end(responses);
}

typedef struct {
	Example__HelloReply_Closure cl;
	void *d;
} Stream;

static void
collect_message(ProtobufCPushStream *st, const ProtobufCMessage *m)
{
	(void) st; (void) m;
}

static void
collect_end(ProtobufCPushStream *st)
{
	Example__HelloReply reply = EXAMPLE__HELLO_REPLY__INIT;
	Stream *ss = st->reader_data;

	reply.message = "collected";
	ss->cl(&reply, NULL, ss->d);
}

static void
collect_error(ProtobufCPushStream *st, const ProtobufCError *error)
{
	Stream *ss = st->reader_data;

	ss->cl(NULL, error, ss->d);
}

static void
collect_destroy(ProtobufCPushStream *st)
{
	free(st->reader_data);
}

static void
greeter_collect(Example__Greeter_Service *s, ProtobufCPushStream *requests,
		Example__HelloReply_Closure cl, void *d)
{
	Stream *ss = calloc(1, sizeof(*ss));
	(void) s;
	test_assert(ss != NULL);
	ss->cl = cl;
	ss->d = d;
	requests->message = collect_message;
	requests->end = collect_end;
	requests->error = collect_error;
	requests->reader_data = ss;
	requests->reader_destroy = collect_destroy;
}

static ProtobufCPushStream *
replies_to(ProtobufCClosure fn, void *data)
{
	return test_responses(&example__hello_reply__descriptor, fn, data);
}

/* ---- asynchronous calls through a caller ---- */

typedef struct {
	int replies, ends;	/* closure calls with a message, and NULL */
	int statuses;
	ProtobufCErrorCode status;
	int replies_at_status, ends_at_status;
} Record;

static void
rec_reply(const Example__HelloReply *r, const ProtobufCError *error, void *d)
{
	Record *rec = d;

	test_assert(r == NULL || error == NULL);
	test_assert(pthread_equal(pthread_self(), main_thread));
	test_assert(rec->statuses == 0);	/* the status is last */
	if (r != NULL)
		rec->replies++;
	else
		rec->ends++;
}

static void
rec_status(const ProtobufCGrpc2CallStatus *status, void *d)
{
	Record *rec = d;

	test_assert(pthread_equal(pthread_self(), main_thread));
	rec->statuses++;
	test_assert(status->struct_size >= sizeof *status);
	rec->status = status->code;
	rec->replies_at_status = rec->replies;
	rec->ends_at_status = rec->ends;
}

static Record r_unary, r_many, r_collect, r_none, r_timeout, r_dead, r_backoff,
	r_foreign, r_sync;

static void
check(const Record *r, ProtobufCErrorCode status, int replies, int ends)
{
	test_assert(r->statuses == 1);
	test_assert(r->status == status);
	test_assert(r->replies == replies && r->ends == ends);
	test_assert(r->replies_at_status == replies && r->ends_at_status == ends);
}

static void
caller_for(ProtobufCGrpc2ClientCaller *caller, ProtobufCService *handle,
	   Record *rec)
{
	test_assert(protobuf_c_grpc2_client_caller_init(caller, handle) == 0);
	caller->status = rec_status;
	caller->data = rec;
}

/* each call's caller is gone (and scribbled on) before the call is over */
static void
start_async_calls(void)
{
	Example__HelloRequest req = EXAMPLE__HELLO_REQUEST__INIT;
	ProtobufCGrpc2ClientCaller caller;
	TestUp *in;

	req.name = "a";
	caller_for(&caller, svc, &r_unary);
	example__greeter__say_hello(&caller.service, &req, rec_reply, &r_unary);

	req.count = 3;
	caller_for(&caller, svc, &r_many);
	example__greeter__say_hello_many(&caller.service, &req,
		replies_to((ProtobufCClosure) rec_reply, &r_many));

	caller_for(&caller, svc, &r_collect);
	in = test_up(&example__hello_request__descriptor);
	example__greeter__collect(&caller.service, in->stream, rec_reply,
				  &r_collect);
	test_send(in, &req.base);
	test_end(in);

	req.name = "none";
	caller_for(&caller, svc, &r_none);
	example__greeter__say_hello(&caller.service, &req, rec_reply, &r_none);

	req.name = "park";
	caller_for(&caller, svc, &r_timeout);
	caller.timeout_ms = 50;
	example__greeter__say_hello(&caller.service, &req, rec_reply,
				    &r_timeout);

	/* nothing listens there */
	caller_for(&caller, dead_svc, &r_dead);
	example__greeter__say_hello(&caller.service, &req, rec_reply, &r_dead);

	memset(&caller, 0xaa, sizeof caller);
}

/* ---- the waiting calls ---- */

static ProtobufCGrpc2SyncCallResult
say(ProtobufCService *service, const char *name)
{
	Example__HelloRequest req = EXAMPLE__HELLO_REQUEST__INIT;

	req.name = (char *) name;
	return protobuf_c_grpc2_client_call_sync(service, M_SAY_HELLO,
						 &req.base);
}

static void
expect(ProtobufCGrpc2SyncCallResult r, ProtobufCErrorCode status)
{
	if (r.status->code != status)
		fprintf(stderr, "sync: status %s (%s), want %s\n",
			protobuf_c_grpc2_status_name(r.status->code),
			r.status->message ? r.status->message : "",
			protobuf_c_grpc2_status_name(status));
	test_assert(r.status->code == status);
	test_assert((r.response != NULL) == (status == PROTOBUF_C_ERROR_OK));
	test_assert((r.destroy != NULL) == (r.response != NULL));
	protobuf_c_grpc2_sync_call_result_clear(&r);
	test_assert(r.response == NULL && r.status == NULL);
	protobuf_c_grpc2_sync_call_result_clear(&r);	/* harmless */
}

static void *
worker(void *unused)
{
	Example__HelloRequest req = EXAMPLE__HELLO_REQUEST__INIT;
	Example__HelloReply other = EXAMPLE__HELLO_REPLY__INIT;
	ProtobufCGrpc2SyncCallResult r;
	ProtobufCGrpc2ClientCaller caller;
	int i;
	(void) unused;

	for (i = 0; i < 20; i++) {
		char name[16], want[32];

		snprintf(name, sizeof name, "w%d", i);
		snprintf(want, sizeof want, "Hello, w%d!", i);
		r = say(svc, name);
		test_assert(r.status->code == PROTOBUF_C_ERROR_OK);
		test_assert(r.response->descriptor == &example__hello_reply__descriptor);
		test_assert(strcmp(((Example__HelloReply *) r.response)->message,
				   want) == 0);
		expect(r, PROTOBUF_C_ERROR_OK);
	}

	r = say(svc, "none");
	test_assert(r.status->code != PROTOBUF_C_ERROR_OK && r.response == NULL);
	protobuf_c_grpc2_sync_call_result_clear(&r);

	/* a caller's timeout applies, and its status_fn has run on return */
	caller_for(&caller, svc, &r_sync);
	caller.timeout_ms = 50;
	expect(say(&caller.service, "park"), PROTOBUF_C_ERROR_DEADLINE_EXCEEDED);
	test_assert(r_sync.statuses == 1);
	test_assert(r_sync.status == PROTOBUF_C_ERROR_DEADLINE_EXCEEDED);

	/* an ordinary call through a caller, from this thread */
	req.name = "f";
	caller_for(&caller, svc, &r_foreign);
	example__greeter__say_hello(&caller.service, &req, rec_reply,
				    &r_foreign);

	expect(say(dead_svc, "x"), PROTOBUF_C_ERROR_UNAVAILABLE);

	/* refused */
	expect(say(plain_svc, "x"), PROTOBUF_C_ERROR_FAILED_PRECONDITION);
	expect(say(&greeter.base, "x"), PROTOBUF_C_ERROR_INVALID_ARGUMENT);
	expect(protobuf_c_grpc2_client_call_sync(svc, M_SAY_HELLO_MANY, &req.base),
	       PROTOBUF_C_ERROR_INVALID_ARGUMENT);
	expect(protobuf_c_grpc2_client_call_sync(svc, M_COLLECT, &req.base),
	       PROTOBUF_C_ERROR_INVALID_ARGUMENT);
	expect(protobuf_c_grpc2_client_call_sync(svc, 99, &req.base),
	       PROTOBUF_C_ERROR_INVALID_ARGUMENT);
	expect(protobuf_c_grpc2_client_call_sync(svc, M_SAY_HELLO, &other.base),
	       PROTOBUF_C_ERROR_INVALID_ARGUMENT);
	expect(protobuf_c_grpc2_client_call_sync(svc, M_SAY_HELLO, NULL),
	       PROTOBUF_C_ERROR_INVALID_ARGUMENT);

	/* freeing the client lets a waiting thread go */
	expect(say(svc, "park-free"), PROTOBUF_C_ERROR_UNAVAILABLE);

	atomic_store(&worker_done, 1);
	return NULL;
}

/* ---- running it ---- */

static void
free_cb(void *unused)
{
	(void) unused;
	protobuf_c_grpc2_client_free(client);
	client = NULL;
}

static void
finish(void)
{
	Example__HelloReply reply = EXAMPLE__HELLO_REPLY__INIT;
	int i;

	reply.message = "late";
	for (i = 0; i < n_parked; i++)
		parked[i].cl(&reply, NULL, parked[i].d);
	protobuf_c_grpc2_client_free(dead_client);
	protobuf_c_grpc2_client_free(plain_client);
	protobuf_c_grpc2_server_free(server);
	timer_io->timer_free(timer_io, watchdog);
	timer_io->timer_free(timer_io, free_timer);
	timer_io->timer_free(timer_io, tick_timer);
	timer_io->destroy(timer_io);
}

static void
tick_cb(void *unused)
{
	static int backoff_tried;
	(void) unused;

	/* once the first attempt has failed, the next call fails at once */
	if (!backoff_tried && r_dead.statuses == 1) {
		Example__HelloRequest req = EXAMPLE__HELLO_REQUEST__INIT;
		ProtobufCGrpc2ClientCaller caller;

		backoff_tried = 1;
		req.name = "x";
		caller_for(&caller, dead_svc, &r_backoff);
		example__greeter__say_hello(&caller.service, &req, rec_reply,
					    &r_backoff);
		test_assert(r_backoff.statuses == 1);	/* before returning */
	}
	if (backoff_tried && atomic_load(&worker_done) && r_unary.statuses &&
	    r_many.statuses && r_collect.statuses && r_none.statuses &&
	    r_timeout.statuses && r_foreign.statuses)
		finish();
	else
		timer_io->timer_start(timer_io, tick_timer, 10);
}

static void
watchdog_cb(void *unused)
{
	(void) unused;
	fprintf(stderr, "sync: timed out\n");
	abort();
}

static ProtobufCGrpc2Client *
new_client(unsigned port, int thread_safe, ProtobufCService **service)
{
	ProtobufCGrpc2ClientOptions co = PROTOBUF_C_GRPC2_CLIENT_OPTIONS_INIT;
	ProtobufCGrpc2Client *c;

	co.host = "127.0.0.1";
	co.port = port;
	co.io = test_loop_new_io(loop);
	co.thread_safe = thread_safe;
	co.initial_backoff_ms = 60000;
	c = protobuf_c_grpc2_client_new(&co);
	test_assert(c != NULL);
	*service = protobuf_c_grpc2_client_get_service(c,
					&example__greeter__descriptor);
	test_assert(*service != NULL);
	return c;
}

int
main(void)
{
	ProtobufCService *services[] = { &greeter.base };
	ProtobufCGrpc2ServerOptions so = PROTOBUF_C_GRPC2_SERVER_OPTIONS_INIT;
	ProtobufCGrpc2ClientCaller caller;
	pthread_t th;
	unsigned port = test_free_port();

	main_thread = pthread_self();
	greeter = (Example__Greeter_Service) EXAMPLE__GREETER__INIT(greeter_);

	loop = test_loop_new();
	test_assert(loop != NULL);
	so.services = services;
	so.n_services = 1;
	so.io = test_loop_new_io(loop);
	server = protobuf_c_grpc2_server_new(&so);
	test_assert(server != NULL);
	test_assert(protobuf_c_grpc2_server_listen(server, "127.0.0.1", port) == 0);

	client = new_client(port, 1, &svc);
	dead_client = new_client(test_free_port(), 1, &dead_svc);
	plain_client = new_client(port, 0, &plain_svc);

	/* only a client's handle can be wrapped */
	test_assert(protobuf_c_grpc2_client_caller_init(&caller, &greeter.base) == -1);
	test_assert(protobuf_c_grpc2_client_service_set_timeout_ms(svc, 20000) == 0);
	test_assert(protobuf_c_grpc2_client_caller_init(&caller, svc) == 0);
	test_assert(caller.timeout_ms == 20000);

	/* waiting on the loop thread would never end */
	expect(say(svc, "x"), PROTOBUF_C_ERROR_FAILED_PRECONDITION);

	timer_io = test_loop_new_io(loop);
	timer_io->ref(timer_io);
	tick_timer = timer_io->timer_new(timer_io, tick_cb, NULL);
	free_timer = timer_io->timer_new(timer_io, free_cb, NULL);
	watchdog = timer_io->timer_new(timer_io, watchdog_cb, NULL);
	timer_io->timer_start(timer_io, watchdog, 30000);
	timer_io->timer_start(timer_io, tick_timer, 10);

	start_async_calls();
	test_assert(pthread_create(&th, NULL, worker, NULL) == 0);
	test_loop_run(loop);
	test_assert(pthread_join(th, NULL) == 0);

	check(&r_unary, PROTOBUF_C_ERROR_OK, 1, 0);
	check(&r_many, PROTOBUF_C_ERROR_OK, 3, 1);
	check(&r_collect, PROTOBUF_C_ERROR_OK, 1, 0);
	test_assert(r_none.status != PROTOBUF_C_ERROR_OK);
	check(&r_none, r_none.status, 0, 1);
	check(&r_timeout, PROTOBUF_C_ERROR_DEADLINE_EXCEEDED, 0, 1);
	check(&r_dead, PROTOBUF_C_ERROR_UNAVAILABLE, 0, 1);
	check(&r_backoff, PROTOBUF_C_ERROR_UNAVAILABLE, 0, 1);
	check(&r_foreign, PROTOBUF_C_ERROR_OK, 1, 0);
	test_assert(test_loop_close(loop) == 0);
	printf("sync (%s): ok\n", test_backend_name());
	return 0;
}
