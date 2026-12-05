/*
 * Loopback test: a grpc2 client connection and a grpc2 server connection
 * are connected in memory and driven by a simple pump.
 */
#include "t/test-assert.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "protobuf-c-grpc2/protobuf-c-grpc2.h"
#include "t/loopback.pb-c.h"

/* ---- server implementation ---- */

typedef struct {
	ProtobufCInputStream base;
	int sum;
	int echo;
	int destroyed;
	ProtobufCClosure closure;
	void *closure_data;
} ServerStream;

static int server_streams_destroyed;

static void
impl_unary(Loopback__Counter_Service *s, const Loopback__Req *in,
	   Loopback__Rsp_Closure cl, void *d)
{
	Loopback__Rsp rsp = LOOPBACK__RSP__INIT;
	(void) s;
	rsp.n = in->n + 1;
	rsp.text = in->text;
	cl(&rsp, d);
}

static void
impl_down(Loopback__Counter_Service *s, const Loopback__Req *in,
	  Loopback__Rsp_Closure cl, void *d)
{
	int i;
	(void) s;
	for (i = in->n; i > 0; i--) {
		Loopback__Rsp rsp = LOOPBACK__RSP__INIT;
		rsp.n = i;
		cl(&rsp, d);
	}
	cl(NULL, d);
}

/* NULL ends the stream: answer, and release it. */
static protobuf_c_boolean
ss_send(ProtobufCInputStream *st, const ProtobufCMessage *m)
{
	ServerStream *ss = (ServerStream *) st;
	if (m != NULL) {
		const Loopback__Req *r = (const Loopback__Req *) m;
		ss->sum += r->n;
		if (ss->echo) {
			Loopback__Rsp rsp = LOOPBACK__RSP__INIT;
			rsp.n = r->n * 10;
			ss->closure(&rsp.base, ss->closure_data);
		}
		if (ss->echo == 2)	/* finishes the call from inside send() */
			ss->closure(NULL, ss->closure_data);
		return 1;
	}
	if (ss->echo == 2) {
		/* the call is over already */
	} else if (ss->echo) {
		ss->closure(NULL, ss->closure_data);
	} else {
		Loopback__Rsp rsp = LOOPBACK__RSP__INIT;
		rsp.n = ss->sum;
		ss->closure(&rsp.base, ss->closure_data);
	}
	server_streams_destroyed++;
	free(st);
	return 1;
}

static ProtobufCInputStream *
new_server_stream(const Loopback__Req *in, ProtobufCClosure cl, void *d, int echo)
{
	ServerStream *ss = calloc(1, sizeof(*ss));
	ss->base.send = ss_send;
	ss->base.input_descriptor = &loopback__req__descriptor;
	ss->closure = cl;
	ss->closure_data = d;
	ss->echo = echo;
	if (in != NULL)
		ss_send(&ss->base, &in->base);
	return &ss->base;
}

static ProtobufCInputStream *
impl_up(Loopback__Counter_Service *s, const Loopback__Req *in,
	Loopback__Rsp_Closure cl, void *d)
{
	(void) s;
	return new_server_stream(in, (ProtobufCClosure) cl, d, 0);
}

static ProtobufCInputStream *
impl_both(Loopback__Counter_Service *s, const Loopback__Req *in,
	  Loopback__Rsp_Closure cl, void *d)
{
	(void) s;
	return new_server_stream(in, (ProtobufCClosure) cl, d, 1);
}

static void
impl_fail(Loopback__Counter_Service *s, const Loopback__Req *in,
	  Loopback__Rsp_Closure cl, void *d)
{
	(void) s; (void) in;
	cl(NULL, d);
}

/* Hold: stash the response closure so it can be called after the call died. */
static ProtobufCClosure held_closure;
static void *held_closure_data;

static ProtobufCInputStream *
impl_hold(Loopback__Counter_Service *s, const Loopback__Req *in,
	  Loopback__Rsp_Closure cl, void *d)
{
	(void) s; (void) in;
	held_closure = (ProtobufCClosure) cl;
	held_closure_data = d;
	return new_server_stream(NULL, (ProtobufCClosure) cl, d, 0);
}

/* Reject: fail immediately, before consuming any of the input stream. */
static ProtobufCInputStream *
impl_reject(Loopback__Counter_Service *s, const Loopback__Req *in,
	    Loopback__Rsp_Closure cl, void *d)
{
	(void) s; (void) in;
	cl(NULL, d);
	return new_server_stream(NULL, (ProtobufCClosure) cl, d, 0);
}

/* Early: echoes the first message and finishes the call from inside send(). */
static ProtobufCInputStream *
impl_early(Loopback__Counter_Service *s, const Loopback__Req *in,
	   Loopback__Rsp_Closure cl, void *d)
{
	(void) s;
	return new_server_stream(in, (ProtobufCClosure) cl, d, 2);
}

/* ---- pump ---- */

static void
pump(ProtobufCGrpc2Conn *a, ProtobufCGrpc2Conn *b)
{
	uint8_t buf[16384];
	int moved;
	int rounds = 0;

	do {
		ssize_t n;
		moved = 0;
		while ((n = protobuf_c_grpc2_conn_write(a, buf, sizeof buf)) > 0) {
			int rv = protobuf_c_grpc2_conn_read(b, buf, (size_t) n);
			test_assert(rv == 0);
			moved = 1;
		}
		test_assert(n == 0);
		while ((n = protobuf_c_grpc2_conn_write(b, buf, sizeof buf)) > 0) {
			int rv = protobuf_c_grpc2_conn_read(a, buf, (size_t) n);
			test_assert(rv == 0);
			moved = 1;
		}
		test_assert(n == 0);
		test_assert(++rounds < 1000);
	} while (moved);
}

/* ---- client side recording ---- */

static int rsp_n[64];
static int rsp_count;
static int rsp_end;
static int last_status = -1;
static char last_message[128];
static int server_status = -1;
static int server_done_count;

static void
reset(void)
{
	rsp_count = rsp_end = 0;
	last_status = -1;
	last_message[0] = 0;
	server_status = -1;
	server_done_count = 0;
}

static void
on_rsp(const Loopback__Rsp *r, void *d)
{
	(void) d;
	if (r == NULL) {
		rsp_end++;
		return;
	}
	rsp_n[rsp_count++] = r->n;
}

static void
on_server_done(const ProtobufCMethodDescriptor *m,
	const ProtobufCGrpc2CallStatus *call_status, void *ud)
{
	ProtobufCGrpc2Status status = call_status->code;
	const char *message = call_status->message;

	(void) m; (void) message; (void) ud;
	server_status = status;
	server_done_count++;
}

static void
on_done(const ProtobufCMethodDescriptor *m,
	const ProtobufCGrpc2CallStatus *call_status, void *ud)
{
	ProtobufCGrpc2Status status = call_status->code;
	const char *message = call_status->message;

	(void) m; (void) ud;
	last_status = status;
	snprintf(last_message, sizeof last_message, "%s", message ? message : "");
}

/* ---- teardown and cancellation ---- */

static void
new_pair(ProtobufCGrpc2Server *server, const ProtobufCGrpc2ConnOptions *copts,
	 const ProtobufCGrpc2ConnOptions *sopts, ProtobufCGrpc2Conn **cc, ProtobufCGrpc2Conn **sc,
	 ProtobufCService **client)
{
	*sc = protobuf_c_grpc2_conn_server_new(server, sopts);
	*cc = protobuf_c_grpc2_conn_client_new(copts);
	test_assert(*sc != NULL && *cc != NULL);
	*client = protobuf_c_grpc2_conn_client_service(*cc, &loopback__counter__descriptor);
	test_assert(*client != NULL);
}

static void
check_still_works(ProtobufCGrpc2Conn *cc, ProtobufCGrpc2Conn *sc, ProtobufCService *client)
{
	Loopback__Req req = LOOPBACK__REQ__INIT;

	reset();
	req.n = 1;
	loopback__counter__unary(client, &req, on_rsp, NULL);
	pump(cc, sc);
	test_assert(rsp_count == 1 && rsp_n[0] == 2 && last_status == PROTOBUF_C_GRPC2_OK);
}

static void
test_teardown_and_cancel(ProtobufCGrpc2Server *server, const ProtobufCGrpc2ConnOptions *copts,
			 const ProtobufCGrpc2ConnOptions *sopts, ProtobufCGrpc2Conn *cc,
			 ProtobufCGrpc2Conn *sc, ProtobufCService *client)
{
	ProtobufCGrpc2Conn *cc2, *sc2;
	ProtobufCService *client2;
	Loopback__Req req = LOOPBACK__REQ__INIT;
	Loopback__Req__InputStream *in;
	Loopback__Rsp late = LOOPBACK__RSP__INIT;
	int destroyed_before;

	/* 1. client freed with a unary call that was never transmitted */
	new_pair(server, copts, sopts, &cc2, &sc2, &client2);
	reset();
	req.n = 1;
	loopback__counter__unary(client2, &req, on_rsp, NULL);
	protobuf_c_grpc2_conn_free(cc2);
	test_assert(rsp_count == 0 && rsp_end == 1 && last_status == PROTOBUF_C_GRPC2_UNAVAILABLE);
	protobuf_c_grpc2_conn_free(sc2);
	puts("teardown: client freed, unary in flight ok");

	/* 2. client freed while the application still holds an input stream */
	new_pair(server, copts, sopts, &cc2, &sc2, &client2);
	reset();
	in = loopback__counter__up(client2, NULL, on_rsp, NULL);
	req.n = 5;
	test_assert(loopback__req__input_stream__send(in, &req));
	pump(cc2, sc2);
	protobuf_c_grpc2_conn_free(cc2);
	test_assert(rsp_end == 1 && last_status == PROTOBUF_C_GRPC2_UNAVAILABLE);
	test_assert(!loopback__req__input_stream__send(in, &req));	/* conn is gone */
	test_assert(!loopback__req__input_stream__send(in, NULL));	/* releases it */
	destroyed_before = server_streams_destroyed;
	protobuf_c_grpc2_conn_free(sc2);	/* destroys the server's input stream */
	test_assert(server_streams_destroyed == destroyed_before + 1);
	puts("teardown: client freed, input stream held ok");

	/* 3. server freed with bidirectional calls in flight */
	new_pair(server, copts, sopts, &cc2, &sc2, &client2);
	reset();
	destroyed_before = server_streams_destroyed;
	in = loopback__counter__both(client2, NULL, on_rsp, NULL);
	req.n = 1;
	loopback__req__input_stream__send(in, &req);
	pump(cc2, sc2);
	test_assert(rsp_count == 1);
	protobuf_c_grpc2_conn_free(sc2);
	test_assert(server_streams_destroyed == destroyed_before + 1);
	test_assert(server_done_count == 0 || server_status != PROTOBUF_C_GRPC2_OK);
	/* the client notices when it next talks to the dead server; here we
	 * just free it, which completes the call */
	protobuf_c_grpc2_conn_free(cc2);
	test_assert(rsp_end == 1 && last_status == PROTOBUF_C_GRPC2_UNAVAILABLE);
	test_assert(!loopback__req__input_stream__send(in, NULL));	/* releases it */
	puts("teardown: server freed, bidi in flight ok");

	/* 4. the end of the request stream releases the server's stream */
	reset();
	destroyed_before = server_streams_destroyed;
	in = loopback__counter__both(client, NULL, on_rsp, NULL);
	req.n = 3;
	loopback__req__input_stream__send(in, &req);
	pump(cc, sc);
	test_assert(rsp_count == 1 && rsp_n[0] == 30);
	test_assert(server_streams_destroyed == destroyed_before);
	test_assert(loopback__req__input_stream__send(in, NULL));
	pump(cc, sc);
	test_assert(rsp_end == 1 && last_status == PROTOBUF_C_GRPC2_OK);
	test_assert(server_streams_destroyed == destroyed_before + 1);
	test_assert(server_done_count == 1 && server_status == PROTOBUF_C_GRPC2_OK);
	check_still_works(cc, sc, client);
	puts("end of stream releases both ends ok");

	/* 5. the handler finishes the call from inside send(msg): its stream
	 * is ended once that returns, not under its feet */
	reset();
	destroyed_before = server_streams_destroyed;
	in = loopback__counter__early(client, NULL, on_rsp, NULL);
	req.n = 4;
	loopback__req__input_stream__send(in, &req);
	pump(cc, sc);
	test_assert(rsp_count == 1 && rsp_n[0] == 40 && rsp_end == 1);
	test_assert(last_status == PROTOBUF_C_GRPC2_OK);
	test_assert(server_streams_destroyed == destroyed_before + 1);
	test_assert(!loopback__req__input_stream__send(in, NULL));	/* call is over */
	check_still_works(cc, sc, client);
	puts("handler finishes inside send ok");

	/* 6. server rejects before the client has finished sending */
	reset();
	destroyed_before = server_streams_destroyed;
	in = loopback__counter__reject(client, NULL, on_rsp, NULL);
	pump(cc, sc);
	test_assert(rsp_end == 1 && rsp_count == 0 && last_status == PROTOBUF_C_GRPC2_UNKNOWN);
	req.n = 1;
	loopback__req__input_stream__send(in, &req);	/* may or may not be accepted */
	pump(cc, sc);
	test_assert(!loopback__req__input_stream__send(in, &req));
	loopback__req__input_stream__send(in, NULL);	/* releases it */
	pump(cc, sc);
	test_assert(server_streams_destroyed == destroyed_before + 1);
	test_assert(rsp_end == 1);			/* closure not called again */
	check_still_works(cc, sc, client);
	puts("cancel: server rejects early ok");

	/* 7. server connection freed while a handler still holds its closure */
	new_pair(server, copts, sopts, &cc2, &sc2, &client2);
	reset();
	held_closure = NULL;
	in = loopback__counter__hold(client2, NULL, on_rsp, NULL);
	pump(cc2, sc2);
	test_assert(held_closure != NULL);
	protobuf_c_grpc2_conn_free(sc2);
	late.n = 5;
	held_closure(&late.base, held_closure_data);	/* ignored */
	held_closure(NULL, held_closure_data);		/* final: releases */
	protobuf_c_grpc2_conn_free(cc2);
	loopback__req__input_stream__send(in, NULL);	/* releases it */
	puts("teardown: stale closure after server freed ok");

	/* 8. cancelling an output-streaming call is by destroying the conn
	 * only; a call that completes normally frees everything */
	reset();
	req.n = 3;
	loopback__counter__down(client, &req, on_rsp, NULL);
	pump(cc, sc);
	test_assert(rsp_count == 3 && rsp_end == 1);
	puts("teardown tests ok");
}

int
main(void)
{
	Loopback__Counter_Service impl = LOOPBACK__COUNTER__INIT(impl_);
	ProtobufCGrpc2Server *server = protobuf_c_grpc2_server_new(NULL);
	ProtobufCGrpc2ConnOptions copts;
	ProtobufCGrpc2ConnOptions sopts;
	ProtobufCGrpc2Conn *cc, *sc;
	ProtobufCService *client;
	Loopback__Req req = LOOPBACK__REQ__INIT;
	Loopback__Req__InputStream *in;
	int i;

	copts = (ProtobufCGrpc2ConnOptions) PROTOBUF_C_GRPC2_CONN_OPTIONS_INIT;
	sopts = (ProtobufCGrpc2ConnOptions) PROTOBUF_C_GRPC2_CONN_OPTIONS_INIT;
	copts.on_call_done = on_done;
	sopts.on_call_done = on_server_done;
	test_assert(server != NULL);
	test_assert(protobuf_c_grpc2_server_add_service(server, &impl.base) == 0);
	test_assert(protobuf_c_grpc2_server_add_service(server, &impl.base) == -1);

	sc = protobuf_c_grpc2_conn_server_new(server, &sopts);
	cc = protobuf_c_grpc2_conn_client_new(&copts);
	test_assert(sc != NULL && cc != NULL);
	client = protobuf_c_grpc2_conn_client_service(cc, &loopback__counter__descriptor);
	test_assert(client != NULL);

	/* unary */
	reset();
	req.n = 41;
	req.text = "hello";
	loopback__counter__unary(client, &req, on_rsp, NULL);
	pump(cc, sc);
	test_assert(rsp_count == 1 && rsp_n[0] == 42 && rsp_end == 0);
	test_assert(last_status == PROTOBUF_C_GRPC2_OK);
	puts("unary ok");

	/* server streaming */
	reset();
	req.n = 5;
	loopback__counter__down(client, &req, on_rsp, NULL);
	pump(cc, sc);
	test_assert(rsp_count == 5 && rsp_end == 1);
	for (i = 0; i < 5; i++)
		test_assert(rsp_n[i] == 5 - i);
	test_assert(last_status == PROTOBUF_C_GRPC2_OK);
	puts("server streaming ok");

	/* client streaming; no first message */
	reset();
	in = loopback__counter__up(client, NULL, on_rsp, NULL);
	test_assert(in != NULL);
	for (i = 1; i <= 3; i++) {
		req.n = i;
		test_assert(loopback__req__input_stream__send(in, &req));
	}
	pump(cc, sc);
	test_assert(rsp_count == 0);
	test_assert(loopback__req__input_stream__send(in, NULL));	/* the end */
	pump(cc, sc);
	test_assert(rsp_count == 1 && rsp_n[0] == 6);
	test_assert(last_status == PROTOBUF_C_GRPC2_OK);
	puts("client streaming ok");

	/* client streaming; first message given to invoke */
	reset();
	req.n = 100;
	in = loopback__counter__up(client, &req, on_rsp, NULL);
	req.n = 1;
	loopback__req__input_stream__send(in, &req);
	loopback__req__input_stream__send(in, NULL);
	pump(cc, sc);
	test_assert(rsp_count == 1 && rsp_n[0] == 101);
	puts("client streaming (first message) ok");

	/* bidirectional: server answers while client is still sending */
	reset();
	in = loopback__counter__both(client, NULL, on_rsp, NULL);
	req.n = 1;
	loopback__req__input_stream__send(in, &req);
	pump(cc, sc);
	test_assert(rsp_count == 1 && rsp_n[0] == 10 && rsp_end == 0);
	req.n = 2;
	loopback__req__input_stream__send(in, &req);
	pump(cc, sc);
	test_assert(rsp_count == 2 && rsp_n[1] == 20 && rsp_end == 0);
	loopback__req__input_stream__send(in, NULL);
	pump(cc, sc);
	test_assert(rsp_end == 1 && last_status == PROTOBUF_C_GRPC2_OK);
	puts("bidirectional ok");

	/* failure: closure gets NULL, status reported out of band */
	reset();
	loopback__counter__fail(client, &req, on_rsp, NULL);
	pump(cc, sc);
	test_assert(rsp_count == 0 && rsp_end == 1);
	test_assert(last_status == PROTOBUF_C_GRPC2_UNKNOWN);
	puts("failure ok");

	/* big message (multiple DATA frames and flow control) */
	{
		size_t big = 300000;
		char *text = malloc(big + 1);
		memset(text, 'x', big);
		text[big] = 0;
		reset();
		req.n = 7;
		req.text = text;
		loopback__counter__unary(client, &req, on_rsp, NULL);
		pump(cc, sc);
		test_assert(rsp_count == 1 && rsp_n[0] == 8 && last_status == PROTOBUF_C_GRPC2_OK);
		free(text);
		req.text = NULL;
	}
	puts("large message ok");

	test_assert(server_streams_destroyed == 3);

	test_teardown_and_cancel(server, &copts, &sopts, cc, sc, client);

	protobuf_c_grpc2_conn_free(cc);
	protobuf_c_grpc2_conn_free(sc);
	protobuf_c_grpc2_server_free(server);
	puts("loopback: ok");
	return 0;
}
