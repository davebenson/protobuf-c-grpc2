/*
 * files-client-sync: the file store, with calls that wait.
 *
 *   files-client-sync [-j THREADS] [-b] PORT OPERATION...
 *
 * with operations "list", "get NAME FILE" and "put FILE NAME".
 *
 * By default there is no loop thread: the client is a ProtobufCGrpc2SyncClient,
 * whose loop is run by whichever thread is waiting. -j has that many threads
 * share it, taking operations in turn. With -b the loop instead runs on a
 * thread of its own, which also keeps the connection looked after between
 * calls.
 */
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <protobuf-c-grpc2/protobuf-c-grpc2-pipe.h>
#include <protobuf-c-grpc2/protobuf-c-grpc2-synchronous.h>
#include <protobuf-c-grpc2/protobuf-c-grpc2-poll.h>

#include "common.h"

#define MAX_OPS 32
#define MAX_THREADS 16

static ProtobufCService *store;
static FilesOp ops[MAX_OPS];
static int n_ops, next_op, failures;
static pthread_mutex_t mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t cond = PTHREAD_COND_INITIALIZER;

static const ProtobufCError no_memory = {
	PROTOBUF_C_ERROR_RESOURCE_EXHAUSTED, "out of memory"
};

/* ---- the operations ---- */

static void
report(const FilesOp *op, const ProtobufCError *error)
{
	pthread_mutex_lock(&mu);
	files_report(op, error);
	if (error != NULL && error->code != PROTOBUF_C_ERROR_OK)
		failures++;
	pthread_mutex_unlock(&mu);
}

static void
do_list(const FilesOp *op)
{
	Files__Empty empty = FILES__EMPTY__INIT;
	ProtobufCGrpc2SyncCallResult r =
		protobuf_c_grpc2_sync_call(store, M_LIST, &empty.base);
	size_t i;

	if (r.response != NULL) {
		const Files__Listing *l = (const Files__Listing *) r.response;

		for (i = 0; i < l->n_names; i++)
			printf("%s\n", l->names[i]);
	}
	report(op, &r.error);
	protobuf_c_grpc2_sync_call_result_clear(&r);
}

typedef struct {
	const FilesOp *op;
} Saved;

static void
on_saved(const ProtobufCError *error, void *data)
{
	report(((Saved *) data)->op, error);
}

static void
do_get(const FilesOp *op)
{
	ProtobufCGrpc2FileOptions format = files_format(op->path);
	ProtobufCPushStream *file =
		protobuf_c_push_stream_alloc(&files__record__descriptor, NULL);
	Files__Name name = FILES__NAME__INIT;
	ProtobufCPullStream *responses;
	Saved saved = { op };

	name.name = (char *) op->name;
	if (file == NULL ||
	    protobuf_c_grpc2_file_writer(file, op->path, &format, on_saved,
					 &saved) != 0) {
		report(op, &no_memory);
		return;
	}
	responses = protobuf_c_grpc2_sync_call_streaming_output(
		store, M_DOWNLOAD, &name.base);
	if (responses == NULL) {
		protobuf_c_push_stream_error(file, &no_memory);
		return;
	}
	/* every response into the file; its end, or the call's error, too */
	protobuf_c_grpc2_copy(responses, file);
}

static void
do_put(const FilesOp *op)
{
	ProtobufCPullStream *source = files_upload_source(op->path, op->name);
	ProtobufCGrpc2SyncCallResult r;

	if (source == NULL) {
		report(op, &no_memory);
		return;
	}
	/* the call reads the file, and closes it */
	r = protobuf_c_grpc2_sync_call_streaming_input(store, M_UPLOAD,
						       source);
	report(op, &r.error);
	protobuf_c_grpc2_sync_call_result_clear(&r);
}

static void *
worker(void *unused)
{
	(void) unused;
	for (;;) {
		const FilesOp *op;

		pthread_mutex_lock(&mu);
		op = next_op < n_ops ? &ops[next_op++] : NULL;
		pthread_mutex_unlock(&mu);
		if (op == NULL)
			return NULL;
		if (op->kind == OP_LIST)
			do_list(op);
		else if (op->kind == OP_GET)
			do_get(op);
		else
			do_put(op);
	}
}

static void
run_ops(int n_threads)
{
	pthread_t threads[MAX_THREADS];
	int i, started = 0;

	for (i = 1; i < n_threads; i++)
		if (pthread_create(&threads[started], NULL, worker, NULL) == 0)
			started++;
	worker(NULL);		/* this thread is one of them */
	for (i = 0; i < started; i++)
		pthread_join(threads[i], NULL);
}

/* ---- -b: a thread for the loop ---- */

typedef struct {
	unsigned port;
	ProtobufCGrpc2IoSystem *io;	/* NULL until the thread is ready */
	ProtobufCGrpc2Client *client;
	void *alive;			/* keeps the loop running */
	int ready;
} Background;

static void
alive_cb(void *data)
{
	Background *b = data;

	b->io->timer_start(b->io, b->alive, 60 * 1000);
}

static void *
loop_thread(void *arg)
{
	ProtobufCGrpc2ClientOptions o = PROTOBUF_C_GRPC2_CLIENT_OPTIONS_INIT;
	ProtobufCGrpc2PollOptions po = PROTOBUF_C_GRPC2_POLL_OPTIONS_INIT;
	ProtobufCGrpc2PollLoop *loop = protobuf_c_grpc2_poll_loop_new();
	Background *b = arg;

	/* the thread that creates a thread_safe client is its loop thread */
	po.loop = loop;
	b->io = protobuf_c_grpc2_io_system_new_poll(&po);
	b->io->ref(b->io);
	o.host = "127.0.0.1";
	o.port = b->port;
	o.io = b->io;
	o.thread_safe = true;
	b->client = protobuf_c_grpc2_client_new(&o);
	if (b->client != NULL)
		store = protobuf_c_grpc2_client_get_service(
			b->client, &files__file_store__descriptor);
	b->alive = b->io->timer_new(b->io, alive_cb, b);
	alive_cb(b);
	pthread_mutex_lock(&mu);
	b->ready = 1;
	pthread_cond_signal(&cond);
	pthread_mutex_unlock(&mu);
	protobuf_c_grpc2_poll_loop_run(loop);
	protobuf_c_grpc2_poll_loop_run_once(loop, 0);
	protobuf_c_grpc2_poll_loop_close(loop);
	return NULL;
}

/* posted to the loop thread, to end it */
static void
stop_loop(void *data)
{
	Background *b = data;

	protobuf_c_grpc2_client_free(b->client);
	b->io->timer_free(b->io, b->alive);
	b->io->destroy(b->io);
}

static int
with_loop_thread(unsigned port, int n_threads)
{
	Background b;
	pthread_t thread;

	memset(&b, 0, sizeof b);
	b.port = port;
	if (pthread_create(&thread, NULL, loop_thread, &b) != 0)
		return -1;
	pthread_mutex_lock(&mu);
	while (!b.ready)
		pthread_cond_wait(&cond, &mu);
	pthread_mutex_unlock(&mu);
	if (b.client != NULL)
		run_ops(n_threads);
	b.io->post(b.io, stop_loop, &b);
	pthread_join(thread, NULL);
	return b.client != NULL ? 0 : -1;
}

/* ---- without one ---- */

static int
without_loop_thread(unsigned port, int n_threads)
{
	ProtobufCGrpc2ClientOptions o = PROTOBUF_C_GRPC2_CLIENT_OPTIONS_INIT;
	ProtobufCGrpc2PollOptions po = PROTOBUF_C_GRPC2_POLL_OPTIONS_INIT;
	ProtobufCGrpc2PollLoop *loop = protobuf_c_grpc2_poll_loop_new();
	ProtobufCGrpc2SyncClient *client;

	po.loop = loop;
	o.host = "127.0.0.1";
	o.port = port;
	o.io = protobuf_c_grpc2_io_system_new_poll(&po);
	client = protobuf_c_grpc2_sync_client_new(&o);
	if (client == NULL)
		return -1;
	store = protobuf_c_grpc2_sync_client_get_service(
		client, &files__file_store__descriptor);
	run_ops(n_threads);
	protobuf_c_grpc2_sync_client_free(client);
	protobuf_c_grpc2_poll_loop_run_once(loop, 0);
	protobuf_c_grpc2_poll_loop_close(loop);
	return 0;
}

int
main(int argc, char **argv)
{
	int n_threads = 1, background = 0, rv;
	int i = 1;

	for (; i < argc && argv[i][0] == '-'; i++) {
		if (strcmp(argv[i], "-b") == 0)
			background = 1;
		else if (strcmp(argv[i], "-j") == 0 && i + 1 < argc)
			n_threads = atoi(argv[++i]);
		else
			break;
	}
	n_ops = argc - i < 2 ? -1 : files_parse_ops(argc - i - 1, argv + i + 1,
						    ops, MAX_OPS);
	if (n_ops <= 0 || n_threads < 1 || n_threads > MAX_THREADS) {
		fprintf(stderr, "usage: files-client-sync [-j THREADS] [-b] "
			"PORT (list | get NAME FILE | put FILE NAME)...\n");
		return 2;
	}
	rv = background
		? with_loop_thread((unsigned) atoi(argv[i]), n_threads)
		: without_loop_thread((unsigned) atoi(argv[i]), n_threads);
	return rv != 0 || failures != 0;
}
