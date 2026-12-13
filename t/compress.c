/*
 * Message compression: gzip and deflate (the zlib plugin) between a client and
 * a server, in both directions; what is negotiated, what is refused, and the
 * limit on the size of what a message expands to. Runs on every I/O backend.
 */
#include "t/test-assert.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "protobuf-c-grpc2/protobuf-c-grpc2.h"
#include "protobuf-c-grpc2/protobuf-c-grpc2-zlib.h"
#include "greeter.svc.pb-c.h"
#include "free-port.h"
#include "loop-backend.h"

/* ---- compressors that count what they do (each side has its own) ---- */

typedef struct Counting {
	const ProtobufCGrpc2Compressor *real;
	int compressed, decompressed;
} Counting;

static int
count_compress(void *data, const uint8_t *in, size_t n, uint8_t **out, size_t *out_len)
{
	Counting *c = data;

	c->compressed++;
	return c->real->compress(c->real->data, in, n, out, out_len);
}

static int
count_decompress(void *data, const uint8_t *in, size_t n, size_t max,
		 uint8_t **out, size_t *out_len)
{
	Counting *c = data;

	c->decompressed++;
	return c->real->decompress(c->real->data, in, n, max, out, out_len);
}

static void
counting_init(ProtobufCGrpc2Compressor *k, Counting *c,
	      const ProtobufCGrpc2Compressor *real)
{
	memset(c, 0, sizeof *c);
	c->real = real;
	k->name = real->name;
	k->data = c;
	k->compress = count_compress;
	k->decompress = count_decompress;
}

/* ---- the Greeter: replies with the name, so a big request is a big reply ---- */

static void
greeter_say_hello(Example__Greeter_AsyncSvc *s, const Example__HelloRequest *req,
		  Example__HelloReply_AsyncSvcClosure cl, void *d)
{
	Example__HelloReply reply = EXAMPLE__HELLO_REPLY__INIT;
	char *text = malloc(strlen(req->name) + 16);

	(void) s;
	sprintf(text, "Hello, %s!", req->name);
	reply.message = text;
	cl(&reply, NULL, d);
	free(text);
}

static void
greeter_say_hello_many(Example__Greeter_AsyncSvc *s, const Example__HelloRequest *req,
		       ProtobufCPushStream *responses)
{
	(void) s; (void) req;
	protobuf_c_push_stream_end(responses);
}

static void
greeter_collect(Example__Greeter_AsyncSvc *s, ProtobufCPushStream *requests,
		Example__HelloReply_AsyncSvcClosure cl, void *d)
{
	(void) s;
	protobuf_c_push_stream_discard(requests);
	cl(NULL, NULL, d);
}

static Example__Greeter_AsyncSvc greeter;

/* ---- one call, by a client with these options, to a server with those ---- */

typedef struct Side {
	const ProtobufCGrpc2Compressor *const *list;
	size_t n;
	const ProtobufCGrpc2Compressor *send;
	size_t max_message_size;	/* server only */
} Side;

typedef struct Run {
	TestLoop *loop;
	ProtobufCGrpc2Server *server;
	ProtobufCGrpc2Client *client;
	ProtobufCGrpc2IoSystem *tio;
	void *timer;
	int status;
	char *reply;
	size_t reply_len;
	bool replied;
} Run;

static void
finish_cb(void *ud)
{
	Run *r = ud;

	protobuf_c_grpc2_client_free(r->client);
	protobuf_c_grpc2_server_free(r->server);
	r->tio->timer_free(r->tio, r->timer);
	r->tio->destroy(r->tio);
}

static void
run_done(const ProtobufCSvcMethodDescriptor *m, const ProtobufCGrpc2CallStatus *st, void *ud)
{
	Run *r = ud;

	(void) m;
	r->status = st->code;
	r->tio->timer_start(r->tio, r->timer, 0);
}

static void
run_reply(const Example__HelloReply *reply, const ProtobufCError *error, void *d)
{
	Run *r = d;

	(void) error;
	if (reply != NULL) {
		r->replied = true;
		r->reply_len = strlen(reply->message);
		r->reply = strdup(reply->message);
	}
}

/* `name_len` bytes of 'a': compresses very well */
static void
call_once(Run *r, const Side *cs, const Side *ss, size_t name_len)
{
	ProtobufCAsyncSvc *services[] = { &greeter.base };
	ProtobufCGrpc2ServerOptions so = PROTOBUF_C_GRPC2_SERVER_OPTIONS_INIT;
	ProtobufCGrpc2ClientOptions co = PROTOBUF_C_GRPC2_CLIENT_OPTIONS_INIT;
	Example__HelloRequest req = EXAMPLE__HELLO_REQUEST__INIT;
	unsigned port = test_free_port();
	char *name = malloc(name_len + 1);

	memset(r, 0, sizeof *r);
	memset(name, 'a', name_len);
	name[name_len] = 0;
	r->loop = test_loop_new();
	so.services = services;
	so.n_services = 1;
	so.io = test_loop_new_io(r->loop);
	so.compressors = ss->list;
	so.n_compressors = ss->n;
	so.send_compression = ss->send;
	so.max_message_size = ss->max_message_size;
	r->server = protobuf_c_grpc2_server_new(&so);
	test_assert(r->server != NULL);
	test_assert(protobuf_c_grpc2_server_listen(r->server, "127.0.0.1", port) == 0);

	co.host = "127.0.0.1";
	co.port = port;
	co.io = test_loop_new_io(r->loop);
	co.on_call_done = run_done;
	co.user_data = r;
	co.compressors = cs->list;
	co.n_compressors = cs->n;
	co.send_compression = cs->send;
	r->client = protobuf_c_grpc2_client_new(&co);
	test_assert(r->client != NULL);

	r->tio = test_loop_new_io(r->loop);
	r->tio->ref(r->tio);
	r->timer = r->tio->timer_new(r->tio, finish_cb, r);
	req.name = name;
	example__greeter__async_svc__say_hello(
		protobuf_c_grpc2_client_get_service(r->client, &example__greeter__svc_descriptor),
		&req, run_reply, r);
	test_loop_run(r->loop);
	test_assert(test_loop_close(r->loop) == 0);
	free(name);
}

static void
check_reply(const Run *r, size_t name_len)
{
	test_assert(r->status == PROTOBUF_C_ERROR_OK && r->replied);
	test_assert(r->reply_len == name_len + 8);
	test_assert(strncmp(r->reply, "Hello, ", 7) == 0 && r->reply[r->reply_len - 1] == '!');
}

int
main(void)
{
	ProtobufCGrpc2Compressor cgz, sgz, cdf, sdf;
	Counting ccgz, scgz, ccdf, scdf;
	const ProtobufCGrpc2Compressor *clist[2], *slist[2];
	Side cs, ss;
	Run r;
	uint8_t *buf = NULL;
	size_t len = 0;

	greeter = (Example__Greeter_AsyncSvc) EXAMPLE__GREETER__ASYNC_SVC_INIT(greeter_);

	/* the plugin by itself: a round trip, the limit, and corrupt data */
	{
		uint8_t *z = NULL, *back = NULL;
		size_t zlen = 0, backlen = 0;
		uint8_t text[5000];
		int k;

		memset(text, 'x', sizeof text);
		for (k = 0; k < 2; k++) {
			const ProtobufCGrpc2Compressor *c = k ? &protobuf_c_grpc2_zlib_deflate
							      : &protobuf_c_grpc2_zlib_gzip;

			test_assert(c->compress(c->data, text, sizeof text, &z, &zlen) == 0);
			test_assert(zlen < 100);
			test_assert(c->decompress(c->data, z, zlen, sizeof text, &back, &backlen) == 0);
			test_assert(backlen == sizeof text && memcmp(back, text, backlen) == 0);
			free(back);
			/* exactly the limit passes, one less does not */
			test_assert(c->decompress(c->data, z, zlen, sizeof text - 1, &back, &backlen)
				    == PROTOBUF_C_GRPC2_COMPRESS_TOO_LARGE);
			test_assert(c->decompress(c->data, z, zlen - 3, sizeof text, &back, &backlen)
				    == PROTOBUF_C_GRPC2_COMPRESS_ERROR);	/* cut short */
			z[zlen / 2] ^= 0x55;
			test_assert(c->decompress(c->data, z, zlen, sizeof text, &back, &backlen) != 0);
			free(z);
			/* nothing at all */
			test_assert(c->compress(c->data, text, 0, &z, &zlen) == 0);
			test_assert(c->decompress(c->data, z, zlen, 10, &back, &backlen) == 0 && backlen == 0);
			free(z);
			free(back);
		}
		(void) buf; (void) len;
	}

	/* gzip both ways: both messages are compressed, and read back */
	counting_init(&cgz, &ccgz, &protobuf_c_grpc2_zlib_gzip);
	counting_init(&sgz, &scgz, &protobuf_c_grpc2_zlib_gzip);
	clist[0] = &cgz; slist[0] = &sgz;
	memset(&cs, 0, sizeof cs); memset(&ss, 0, sizeof ss);
	cs.list = clist; cs.n = 1; cs.send = &cgz;
	ss.list = slist; ss.n = 1; ss.send = &sgz;
	call_once(&r, &cs, &ss, 10000);
	check_reply(&r, 10000);
	free(r.reply);
	test_assert(ccgz.compressed == 1 && scgz.decompressed == 1);	/* the request */
	test_assert(scgz.compressed == 1 && ccgz.decompressed == 1);	/* the response */
	puts("compress: gzip both ways ok");

	/* a short message is not worth it: sent as it is, both ways */
	counting_init(&cgz, &ccgz, &protobuf_c_grpc2_zlib_gzip);
	counting_init(&sgz, &scgz, &protobuf_c_grpc2_zlib_gzip);
	call_once(&r, &cs, &ss, 10);
	check_reply(&r, 10);
	free(r.reply);
	test_assert(ccgz.compressed == 0 && scgz.compressed == 0);
	test_assert(ccgz.decompressed == 0 && scgz.decompressed == 0);
	puts("compress: short messages are not compressed ok");

	/* the client sends compressed, the server answers as it is (it has no
	 * send_compression), and the client has none to read: both fine */
	counting_init(&cgz, &ccgz, &protobuf_c_grpc2_zlib_gzip);
	counting_init(&sgz, &scgz, &protobuf_c_grpc2_zlib_gzip);
	ss.send = NULL;
	call_once(&r, &cs, &ss, 10000);
	check_reply(&r, 10000);
	free(r.reply);
	test_assert(ccgz.compressed == 1 && scgz.decompressed == 1);
	test_assert(scgz.compressed == 0 && ccgz.decompressed == 0);
	/* a client that does not say it reads gzip is not answered in it, though it sends it */
	counting_init(&cgz, &ccgz, &protobuf_c_grpc2_zlib_gzip);
	counting_init(&sgz, &scgz, &protobuf_c_grpc2_zlib_gzip);
	ss.send = &sgz;
	cs.n = 0;
	call_once(&r, &cs, &ss, 10000);
	check_reply(&r, 10000);
	free(r.reply);
	test_assert(ccgz.compressed == 1 && scgz.decompressed == 1 && scgz.compressed == 0);
	cs.n = 1;
	puts("compress: negotiation ok");

	/* the server compresses its responses only: the client sends plain */
	counting_init(&cgz, &ccgz, &protobuf_c_grpc2_zlib_gzip);
	counting_init(&sgz, &scgz, &protobuf_c_grpc2_zlib_gzip);
	cs.send = NULL;
	call_once(&r, &cs, &ss, 10000);
	check_reply(&r, 10000);
	free(r.reply);
	test_assert(ccgz.compressed == 0 && scgz.decompressed == 0);
	test_assert(scgz.compressed == 1 && ccgz.decompressed == 1);
	cs.send = &cgz;
	puts("compress: responses only ok");

	/* the client uses "deflate", which the server does not know: UNIMPLEMENTED */
	counting_init(&cdf, &ccdf, &protobuf_c_grpc2_zlib_deflate);
	counting_init(&sgz, &scgz, &protobuf_c_grpc2_zlib_gzip);
	clist[0] = &cdf;
	cs.send = &cdf;
	call_once(&r, &cs, &ss, 10000);
	test_assert(r.status == PROTOBUF_C_ERROR_UNIMPLEMENTED && !r.replied);
	test_assert(scgz.decompressed == 0);
	puts("compress: unknown encoding is UNIMPLEMENTED ok");

	/* the server knows both, and answers in "deflate" to the client that asks for it */
	counting_init(&cdf, &ccdf, &protobuf_c_grpc2_zlib_deflate);
	counting_init(&sdf, &scdf, &protobuf_c_grpc2_zlib_deflate);
	counting_init(&sgz, &scgz, &protobuf_c_grpc2_zlib_gzip);
	slist[0] = &sgz; slist[1] = &sdf;
	ss.n = 2;
	ss.send = &sdf;
	call_once(&r, &cs, &ss, 10000);
	check_reply(&r, 10000);
	free(r.reply);
	test_assert(ccdf.compressed == 1 && scdf.decompressed == 1);
	test_assert(scdf.compressed == 1 && ccdf.decompressed == 1);
	puts("compress: deflate ok");

	/* a small message that expands past the server's limit is refused when
	 * it is decompressed, not before: 1 MiB of 'a' is about 1 KiB of gzip */
	counting_init(&cgz, &ccgz, &protobuf_c_grpc2_zlib_gzip);
	counting_init(&sgz, &scgz, &protobuf_c_grpc2_zlib_gzip);
	clist[0] = &cgz; slist[0] = &sgz;
	cs.send = &cgz;
	ss.n = 1;
	ss.send = &sgz;
	ss.max_message_size = 64 * 1024;
	call_once(&r, &cs, &ss, 1024 * 1024);
	test_assert(r.status == PROTOBUF_C_ERROR_RESOURCE_EXHAUSTED && !r.replied);
	test_assert(scgz.decompressed == 1);
	puts("compress: expansion past the limit is refused ok");

	printf("compress[%s]: ok\n", test_backend_name());
	return 0;
}
