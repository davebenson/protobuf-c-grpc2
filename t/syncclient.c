/*
 * ProtobufCGrpc2SyncClient: calls that wait, with the waiting threads taking
 * turns to run the client's loop. The server runs on a thread and loop of its
 * own.
 */
#include "test-assert.h"
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "protobuf-c-grpc2/protobuf-c-grpc2.h"
#include "greeter.pb-c.h"
#include "loop-backend.h"
#include "free-port.h"

enum { M_SAY_HELLO, M_SAY_HELLO_MANY, M_COLLECT };

#define N_THREADS 4
#define N_CALLS 50

/* ---- the service (on the server's thread) ---- */

/* calls of "park" are answered only as the server stops */
#define MAX_PARKED 16
static struct {
	Example__HelloReply_Closure cl;
	void *d;
} parked[MAX_PARKED];
static int n_parked;

static void
greeter_say_hello(Example__Greeter_Service *s, const Example__HelloRequest *req,
		  Example__HelloReply_Closure cl, void *d)
{
	static const ProtobufCError not_found = {
		PROTOBUF_C_ERROR_NOT_FOUND, "nobody of that name"
	};
	Example__HelloReply reply = EXAMPLE__HELLO_REPLY__INIT;
	char text[128];
	(void) s;

	if (strcmp(req->name, "park") == 0) {
		test_assert(n_parked < MAX_PARKED);
		parked[n_parked].cl = cl;
		parked[n_parked++].d = d;
		return;
	}
	if (strcmp(req->name, "nobody") == 0) {
		cl(NULL, &not_found, d);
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
	(void) s; (void) req;
	protobuf_c_push_stream_end(responses);
}

static void
greeter_collect(Example__Greeter_Service *s, ProtobufCPushStream *requests,
		Example__HelloReply_Closure cl, void *d)
{
	(void) s;
	protobuf_c_push_stream_discard(requests);
	cl(NULL, NULL, d);
}

/* ---- the server's thread ---- */

static unsigned port;
static pthread_mutex_t mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t cond = PTHREAD_COND_INITIALIZER;
static ProtobufCGrpc2Server *server;
static ProtobufCGrpc2IoSystem *server_io;

static void *
serve(void *unused)
{
	static Example__Greeter_Service greeter;
	ProtobufCService *services[] = { &greeter.base };
	ProtobufCGrpc2ServerOptions o = PROTOBUF_C_GRPC2_SERVER_OPTIONS_INIT;
	TestLoop *loop = test_loop_new();
	(void) unused;

	test_assert(loop != NULL);
	greeter = (Example__Greeter_Service) EXAMPLE__GREETER__INIT(greeter_);
	o.services = services;
	o.n_services = 1;
	pthread_mutex_lock(&mu);
	server_io = test_loop_new_io(loop);
	o.io = server_io;
	server = protobuf_c_grpc2_server_new(&o);
	test_assert(server != NULL);
	test_assert(protobuf_c_grpc2_server_listen(server, "127.0.0.1", port) == 0);
	pthread_cond_signal(&cond);
	pthread_mutex_unlock(&mu);
	test_loop_run(loop);
	test_assert(test_loop_close(loop) == 0);
	return NULL;
}

static void
stop_server(void *unused)
{
	int i;
	(void) unused;

	protobuf_c_grpc2_server_free(server);
	for (i = 0; i < n_parked; i++)
		parked[i].cl(NULL, NULL, parked[i].d);
}

/* ---- calls ---- */

static ProtobufCService *svc;
static ProtobufCGrpc2SyncClient *client;

static ProtobufCGrpc2SyncCallResult
say(ProtobufCService *service, const char *name)
{
	Example__HelloRequest req = EXAMPLE__HELLO_REQUEST__INIT;

	req.name = (char *) name;
	return protobuf_c_grpc2_sync_call(service, M_SAY_HELLO, &req.base);
}

static void
expect(ProtobufCService *service, const char *name, ProtobufCErrorCode code)
{
	ProtobufCGrpc2SyncCallResult r = say(service, name);

	if (r.error.code != code)
		fprintf(stderr, "syncclient: %s: %s (%s), want %s\n", name,
			protobuf_c_grpc2_status_name(r.error.code),
			r.error.message ? r.error.message : "",
			protobuf_c_grpc2_status_name(code));
	test_assert(r.error.code == code);
	if (code == PROTOBUF_C_ERROR_OK) {
		char want[128];

		snprintf(want, sizeof want, "Hello, %s!", name);
		test_assert(strcmp(((Example__HelloReply *) r.response)->message,
				   want) == 0);
	} else {
		test_assert(r.response == NULL);
	}
	protobuf_c_grpc2_sync_call_result_clear(&r);
}

static void
expect_timeout(void)
{
	ProtobufCGrpc2ClientCaller caller;

	test_assert(protobuf_c_grpc2_client_caller_init(&caller, svc) == 0);
	caller.timeout_ms = 30;
	expect(&caller.service, "park", PROTOBUF_C_ERROR_DEADLINE_EXCEEDED);
}

static void *
worker(void *arg)
{
	long w = (long) arg;
	int i;

	for (i = 0; i < N_CALLS; i++) {
		char name[32];

		snprintf(name, sizeof name, "w%ld-%d", w, i);
		expect(svc, name, PROTOBUF_C_ERROR_OK);
		/* some wait longer than others, and one asks for the loop */
		if (i % 20 == 7)
			expect_timeout();
		if (i == 25)
			test_assert(protobuf_c_grpc2_sync_client_get_service(
					    client,
					    &example__greeter__descriptor) != NULL);
	}
	return NULL;
}

static ProtobufCGrpc2SyncClient *
new_client(unsigned to_port, TestLoop *loop)
{
	ProtobufCGrpc2ClientOptions o = PROTOBUF_C_GRPC2_CLIENT_OPTIONS_INIT;

	o.host = "127.0.0.1";
	o.port = to_port;
	o.io = test_loop_new_io(loop);
	test_assert(o.io != NULL);
	return protobuf_c_grpc2_sync_client_new(&o);
}

int
main(void)
{
	pthread_t server_thread, threads[N_THREADS];
	TestLoop *loop, *dead_loop;
	ProtobufCGrpc2SyncClient *dead;
	ProtobufCService *dead_svc;
	long i;

	port = test_free_port();
	pthread_mutex_lock(&mu);
	test_assert(pthread_create(&server_thread, NULL, serve, NULL) == 0);
	while (server == NULL)
		pthread_cond_wait(&cond, &mu);
	pthread_mutex_unlock(&mu);

	loop = test_loop_new();
	test_assert(loop != NULL);
	client = new_client(port, loop);
	test_assert(client != NULL);
	svc = protobuf_c_grpc2_sync_client_get_service(client,
					&example__greeter__descriptor);
	test_assert(svc != NULL);

	/* one thread: it runs the loop itself */
	expect(svc, "a", PROTOBUF_C_ERROR_OK);
	expect(svc, "b", PROTOBUF_C_ERROR_OK);
	expect(svc, "nobody", PROTOBUF_C_ERROR_NOT_FOUND);
	expect_timeout();
	expect(svc, "c", PROTOBUF_C_ERROR_OK);

	/* several: they take turns */
	for (i = 0; i < N_THREADS; i++)
		test_assert(pthread_create(&threads[i], NULL, worker,
					   (void *) i) == 0);
	for (i = 0; i < N_THREADS; i++)
		test_assert(pthread_join(threads[i], NULL) == 0);

	/* nothing listens there */
	dead_loop = test_loop_new();
	dead = new_client(test_free_port(), dead_loop);
	test_assert(dead != NULL);
	dead_svc = protobuf_c_grpc2_sync_client_get_service(dead,
					&example__greeter__descriptor);
	expect(dead_svc, "x", PROTOBUF_C_ERROR_UNAVAILABLE);
	expect(dead_svc, "x", PROTOBUF_C_ERROR_UNAVAILABLE);	/* backing off */
	protobuf_c_grpc2_sync_client_free(dead);
	test_assert(test_loop_close(dead_loop) == 0);

	protobuf_c_grpc2_sync_client_free(client);
	test_assert(test_loop_close(loop) == 0);

	test_assert(server_io->post(server_io, stop_server, NULL) == 0);
	test_assert(pthread_join(server_thread, NULL) == 0);
	printf("syncclient (%s): ok\n", test_backend_name());
	return 0;
}
