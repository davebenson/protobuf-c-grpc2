/*
 * Per-method statistics of a server and of the client that calls it: unary,
 * server-streaming and client-streaming calls, a failing call, a call seen
 * pending from inside its handler, and calls that fail at once (a client
 * whose connection attempts fail).
 */
#include <assert.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "protobuf-c-grpc2/protobuf-c-grpc2.h"
#include "greeter.pb-c.h"
#include "free-port.h"
#include "loop-backend.h"

static TestLoop *loop;
static ProtobufCGrpc2IoSystem *tio;		/* only for the timers */
static ProtobufCGrpc2Server *server;
static ProtobufCGrpc2Client *client, *dead_client;
static void *finish_timer, *watchdog, *retry_timer;
static size_t n_done, n_dead_done;
static bool finished;
static ProtobufCService *dead_svc;

#define N_CALLS 7		/* on the live client */
#define DEAD_CALLS 2		/* on the client of nobody */

/* ---- looking at the numbers ---- */

typedef struct {
	const ProtobufCServiceDescriptor *want_service;
	ProtobufCGrpc2MethodStats seen[3];	/* by method index */
	size_t n;
} Snapshot;

static void
collect(const ProtobufCGrpc2MethodStats *s, void *data)
{
	Snapshot *snap = data;

	assert(s->struct_size >= sizeof *s);
	assert(s->service == &example__greeter__descriptor);
	assert(s->method >= s->service->methods &&
	       s->method < s->service->methods + s->service->n_methods);
	snap->seen[s->method - s->service->methods] = *s;
	snap->n++;
}

static void
expect(const ProtobufCGrpc2MethodStats *s, uint64_t pending, uint64_t completed,
       uint64_t failed, uint64_t inbound, uint64_t outbound)
{
	if (s->pending != pending || s->completed != completed ||
	    s->failed != failed || s->inbound != inbound ||
	    s->outbound != outbound)
		fprintf(stderr,
			"stats of %s: pending %llu completed %llu failed %llu "
			"in %llu out %llu; wanted %llu %llu %llu %llu %llu\n",
			s->method->name,
			(unsigned long long) s->pending,
			(unsigned long long) s->completed,
			(unsigned long long) s->failed,
			(unsigned long long) s->inbound,
			(unsigned long long) s->outbound,
			(unsigned long long) pending,
			(unsigned long long) completed,
			(unsigned long long) failed,
			(unsigned long long) inbound,
			(unsigned long long) outbound);
	assert(s->pending == pending && s->completed == completed &&
	       s->failed == failed && s->inbound == inbound &&
	       s->outbound == outbound);
}

/* ---- the service ---- */

static int in_flight_seen;

static void
greeter_say_hello(Example__Greeter_Service *s, const Example__HelloRequest *req,
		  Example__HelloReply_Closure cl, void *d)
{
	Example__HelloReply reply = EXAMPLE__HELLO_REPLY__INIT;
	Snapshot snap;
	(void) s;

	/* the call being handled is pending */
	memset(&snap, 0, sizeof snap);
	assert(protobuf_c_grpc2_server_foreach_method_stats(server, collect, &snap) == 0);
	assert(snap.seen[0].pending >= 1);
	in_flight_seen++;

	if (strcmp(req->name, "fail") == 0) {
		cl(NULL, d);
		return;
	}
	reply.message = (char *) req->name;
	cl(&reply, d);
}

static void
greeter_say_hello_many(Example__Greeter_Service *s,
		       const Example__HelloRequest *req,
		       Example__HelloReply_Closure cl, void *d)
{
	Example__HelloReply reply = EXAMPLE__HELLO_REPLY__INIT;
	int i;
	(void) s;

	reply.message = "again";
	for (i = 0; i < req->count; i++)
		cl(&reply, d);
	cl(NULL, d);
}

typedef struct {
	ProtobufCInputStream base;
	int total;
	Example__HelloReply_Closure cl;
	void *d;
} SumStream;

static protobuf_c_boolean
sum_send(ProtobufCInputStream *st, const ProtobufCMessage *m)
{
	SumStream *ss = (SumStream *) st;

	if (m != NULL) {
		ss->total += ((const Example__HelloRequest *) m)->count;
	} else {
		Example__HelloReply reply = EXAMPLE__HELLO_REPLY__INIT;

		reply.message = "sum";
		ss->cl(&reply, ss->d);
		free(ss);
	}
	return 1;
}

static ProtobufCInputStream *
greeter_collect(Example__Greeter_Service *s, const Example__HelloRequest *first,
		Example__HelloReply_Closure cl, void *d)
{
	SumStream *ss = calloc(1, sizeof(*ss));
	(void) s;

	ss->base.send = sum_send;
	ss->base.input_descriptor = &example__hello_request__descriptor;
	ss->cl = cl;
	ss->d = d;
	if (first != NULL)
		sum_send(&ss->base, &first->base);
	return &ss->base;
}

/* ---- the run ---- */

static void
check_everything(void *unused)
{
	Snapshot srv, cli, dead;
	(void) unused;

	memset(&srv, 0, sizeof srv);
	memset(&cli, 0, sizeof cli);
	memset(&dead, 0, sizeof dead);
	assert(protobuf_c_grpc2_server_foreach_method_stats(server, collect, &srv) == 0);
	assert(protobuf_c_grpc2_client_foreach_method_stats(client, collect, &cli) == 0);
	assert(protobuf_c_grpc2_client_foreach_method_stats(dead_client, collect, &dead) == 0);
	assert(srv.n == 3 && cli.n == 3 && dead.n == 3);

	/* SayHello: five calls (one failing... see main); the server answers
	 * those that did not fail, and gets every request */
	expect(&srv.seen[0], 0, 5, 1, 5, 4);
	expect(&cli.seen[0], 0, 5, 1, 4, 5);
	/* SayHelloMany: one request, three responses */
	expect(&srv.seen[1], 0, 1, 0, 1, 3);
	expect(&cli.seen[1], 0, 1, 0, 3, 1);
	/* Collect: three requests, one response */
	expect(&srv.seen[2], 0, 1, 0, 3, 1);
	expect(&cli.seen[2], 0, 1, 0, 1, 3);

	/* the client that could not connect: its calls failed, all of them
	 * counted, none still pending */
	assert(dead.seen[0].pending == 0);
	assert(dead.seen[0].completed == DEAD_CALLS);
	assert(dead.seen[0].failed == DEAD_CALLS);
	assert(dead.seen[0].inbound == 0);
	assert(dead.seen[1].completed == 0 && dead.seen[2].completed == 0);

	assert(in_flight_seen == 5);

	finished = true;
	tio->timer_start(tio, finish_timer, 0);
}

static void
maybe_check(void)
{
	if (!finished && n_done == N_CALLS && n_dead_done == DEAD_CALLS)
		check_everything(NULL);
}

static void
finish_cb(void *unused)
{
	(void) unused;
	protobuf_c_grpc2_client_free(client);
	protobuf_c_grpc2_client_free(dead_client);
	protobuf_c_grpc2_server_free(server);
	tio->timer_free(tio, watchdog);
	tio->timer_free(tio, finish_timer);
	tio->timer_free(tio, retry_timer);
	tio->destroy(tio);
}

static void
watchdog_cb(void *unused)
{
	(void) unused;
	fprintf(stderr, "stats: timed out (%zu of %d calls, %zu of %d dead)\n",
		n_done, N_CALLS, n_dead_done, DEAD_CALLS);
	abort();
}

static void
on_done(const ProtobufCMethodDescriptor *m, int status, const char *msg, void *ud)
{
	(void) m; (void) status; (void) msg; (void) ud;
	n_done++;
	maybe_check();
}

static void
dead_second_call(void *unused)
{
	Example__HelloRequest req = EXAMPLE__HELLO_REQUEST__INIT;
	(void) unused;

	/* by now the failed attempt has put the client into its backoff, so
	 * this call fails at once */
	req.name = "dead";
	example__greeter__say_hello(dead_svc, &req, NULL, NULL);
}

static void
on_dead_done(const ProtobufCMethodDescriptor *m, int status, const char *msg, void *ud)
{
	(void) m; (void) msg; (void) ud;
	assert(status == PROTOBUF_C_GRPC2_UNAVAILABLE);
	n_dead_done++;
	if (n_dead_done == 1)
		tio->timer_start(tio, retry_timer, 20);
	maybe_check();
}

static void
on_reply(const Example__HelloReply *r, void *ud)
{
	(void) r; (void) ud;
}

int
main(void)
{
	ProtobufCService *services[] = { NULL };
	Example__Greeter_Service greeter = EXAMPLE__GREETER__INIT(greeter_);
	ProtobufCGrpc2ServerOptions so = PROTOBUF_C_GRPC2_SERVER_OPTIONS_INIT;
	ProtobufCGrpc2ClientOptions co = PROTOBUF_C_GRPC2_CLIENT_OPTIONS_INIT;
	ProtobufCGrpc2ClientOptions dco = PROTOBUF_C_GRPC2_CLIENT_OPTIONS_INIT;
	Example__HelloRequest req = EXAMPLE__HELLO_REQUEST__INIT;
	Example__HelloRequest__InputStream *in;
	ProtobufCService *svc;
	unsigned port = test_free_port(), dead_port = test_free_port();
	Snapshot snap;
	size_t i;
	int k;

	services[0] = &greeter.base;
	loop = test_loop_new();
	assert(loop != NULL);
	tio = test_loop_new_io(loop);
	tio->ref(tio);
	finish_timer = tio->timer_new(tio, finish_cb, NULL);
	retry_timer = tio->timer_new(tio, dead_second_call, NULL);
	watchdog = tio->timer_new(tio, watchdog_cb, NULL);
	tio->timer_start(tio, watchdog, 30000);

	so.services = services;
	so.n_services = 1;
	so.io = test_loop_new_io(loop);
	server = protobuf_c_grpc2_server_new(&so);
	assert(server != NULL);
	assert(protobuf_c_grpc2_server_listen(server, "127.0.0.1", port) == 0);

	/* before anything has happened: every method listed, all zero */
	memset(&snap, 0, sizeof snap);
	assert(protobuf_c_grpc2_server_foreach_method_stats(server, collect, &snap) == 0);
	assert(snap.n == 3);
	for (i = 0; i < 3; i++)
		expect(&snap.seen[i], 0, 0, 0, 0, 0);
	assert(protobuf_c_grpc2_server_foreach_method_stats(NULL, collect, &snap) == -1);
	assert(protobuf_c_grpc2_server_foreach_method_stats(server, NULL, &snap) == -1);

	co.host = "127.0.0.1";
	co.port = port;
	co.io = test_loop_new_io(loop);
	co.on_call_done = on_done;
	client = protobuf_c_grpc2_client_new(&co);
	assert(client != NULL);
	/* a client lists nothing until it has handed out a service */
	memset(&snap, 0, sizeof snap);
	assert(protobuf_c_grpc2_client_foreach_method_stats(client, collect, &snap) == 0);
	assert(snap.n == 0);
	svc = protobuf_c_grpc2_client_get_service(client, &example__greeter__descriptor);
	assert(svc != NULL);

	req.name = "a";
	for (k = 0; k < 4; k++)
		example__greeter__say_hello(svc, &req, on_reply, NULL);
	req.name = "fail";
	example__greeter__say_hello(svc, &req, on_reply, NULL);
	/* a second handle of the same service adds to the same counters */
	svc = protobuf_c_grpc2_client_get_service(client, &example__greeter__descriptor);
	assert(svc != NULL);
	req.name = "many";
	req.count = 3;
	example__greeter__say_hello_many(svc, &req, on_reply, NULL);
	in = example__greeter__collect(svc, NULL, on_reply, NULL);
	assert(in != NULL);
	for (k = 1; k <= 3; k++) {
		req.count = k;
		example__hello_request__input_stream__send(in, &req);
	}
	example__hello_request__input_stream__send(in, NULL);

	/* nobody listens on dead_port */
	dco.host = "127.0.0.1";
	dco.port = dead_port;
	dco.io = test_loop_new_io(loop);
	dco.on_call_done = on_dead_done;
	dco.initial_backoff_ms = 500;
	dead_client = protobuf_c_grpc2_client_new(&dco);
	assert(dead_client != NULL);
	dead_svc = protobuf_c_grpc2_client_get_service(dead_client,
						       &example__greeter__descriptor);
	assert(dead_svc != NULL);
	req.name = "dead";
	example__greeter__say_hello(dead_svc, &req, NULL, NULL);

	test_loop_run(loop);
	assert(finished);
	printf("stats: ok\n");
	return test_loop_close(loop) != 0;
}
