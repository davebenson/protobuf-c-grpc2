/*
 * etcd-client: a command line client of etcd (https://etcd.io), whose only
 * client API is gRPC. One operation per run, on the poll adapter, over a
 * cleartext connection (etcd's default):
 *
 *   etcd-client [-p PORT] [-h HOST] COMMAND ARGS...
 *
 *   put KEY VALUE [LEASE_ID]   store a value, optionally tied to a lease
 *   get KEY [--prefix]         print KEY=VALUE for the key, or those with the prefix
 *   del KEY [--prefix]         delete; prints "deleted N"
 *   lease-grant TTL            create a lease of TTL seconds; prints its ID
 *   keepalive LEASE_ID [N]     keep a lease alive: prints "ttl T" for each of N
 *                              (default 3) answers, a second apart, on a
 *                              bidirectional stream
 *   watch KEY [--prefix] [N]   print "PUT KEY=VALUE" and "DELETE KEY" as they
 *                              happen, until N events (default 1) have come: a
 *                              bidirectional stream, canceled when it is done
 *
 * The exit status is 0 if the operation succeeded. Defaults: 127.0.0.1:2379.
 * examples/etcd/smoke-test.sh runs it against etcd in a container.
 */
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <protobuf-c-grpc2/protobuf-c-grpc2-poll.h>

#include "etcd.svc.pb-c.h"

static ProtobufCGrpc2Client *client;
static ProtobufCGrpc2IoSystem *io;
static ProtobufCGrpc2PollLoop *loop;
static int failed = 1;
static bool finished;

static void
finish_cb(void *unused)
{
	(void) unused;
	protobuf_c_grpc2_client_free(client);	/* then the loop runs out */
}

/* Ends the run, from the loop (the client is not freed inside its own
 * callbacks). */
static void
finish(int status)
{
	if (finished)
		return;
	finished = true;
	failed = status;
	io->post(io, finish_cb, NULL);
}

static int
report(const ProtobufCError *error)
{
	if (error == NULL)
		return 0;
	fprintf(stderr, "etcd-client: %s%s%s\n",
		protobuf_c_grpc2_status_name(error->code),
		error->message ? ": " : "", error->message ? error->message : "");
	return 1;
}

static ProtobufCBinaryData
bin(const char *s)
{
	ProtobufCBinaryData d;

	d.data = (uint8_t *) s;
	d.len = strlen(s);
	return d;
}

/* The end of the range of the keys that start with `prefix`: the prefix with
 * its last byte one higher (etcd's own convention). Allocated. */
static ProtobufCBinaryData
prefix_end(const char *prefix)
{
	ProtobufCBinaryData d;
	size_t n = strlen(prefix);

	d.len = n;
	d.data = malloc(n + 1);
	memcpy(d.data, prefix, n);
	while (d.len > 0 && d.data[d.len - 1] == 0xff)
		d.len--;
	if (d.len > 0)
		d.data[d.len - 1]++;
	else {
		d.data[0] = 0;		/* every key */
		d.len = 1;
	}
	return d;
}

/* ---- unary calls ---- */

static void
on_put(const Etcdserverpb__PutResponse *r, const ProtobufCError *error, void *d)
{
	(void) d;
	if (r != NULL)
		puts("OK");
	finish(report(error));
}

static void
on_range(const Etcdserverpb__RangeResponse *r, const ProtobufCError *error, void *d)
{
	size_t i;

	(void) d;
	for (i = 0; r != NULL && i < r->n_kvs; i++)
		printf("%.*s=%.*s\n", (int) r->kvs[i]->key.len, r->kvs[i]->key.data,
		       (int) r->kvs[i]->value.len, r->kvs[i]->value.data);
	finish(report(error));
}

static void
on_delete(const Etcdserverpb__DeleteRangeResponse *r, const ProtobufCError *error, void *d)
{
	(void) d;
	if (r != NULL)
		printf("deleted %" PRId64 "\n", r->deleted);
	finish(report(error));
}

static void
on_grant(const Etcdserverpb__LeaseGrantResponse *r, const ProtobufCError *error, void *d)
{
	(void) d;
	if (r != NULL && r->error != NULL && r->error[0] != '\0') {
		fprintf(stderr, "etcd-client: %s\n", r->error);
		finish(1);
		return;
	}
	if (r != NULL)
		printf("lease %" PRId64 " ttl %" PRId64 "\n", r->id, r->ttl);
	finish(report(error));
}

/* ---- the streams ---- */

static int remaining;			/* answers or events still wanted */
static ProtobufCPushStream *requests;	/* what we write to the call */
static int64_t watch_id;
static bool cancelling;

static void
stream_end(ProtobufCPushStream *s)
{
	(void) s;
	finish(cancelling || remaining <= 0 ? 0 : 1);
}

static void
stream_error(ProtobufCPushStream *s, const ProtobufCError *error)
{
	(void) s;
	if (!finished)		/* else it is only the connection closing */
		finish(report(error) || 1);
}

static void
watch_message(ProtobufCPushStream *s, const ProtobufCMessage *m)
{
	const Etcdserverpb__WatchResponse *r = (const Etcdserverpb__WatchResponse *) m;
	size_t i;

	(void) s;
	if (r->canceled && cancelling) {
		/* etcd keeps a watch stream open until the call is dropped: our
		 * cancel being answered is all of it that we wanted */
		finish(0);
		return;
	}
	if (r->created) {
		watch_id = r->watch_id;
		puts("created");
		fflush(stdout);		/* a script waits for this */
	}
	for (i = 0; i < r->n_events && remaining > 0; i++) {
		const Etcdserverpb__Event *e = r->events[i];

		if (e->type == ETCDSERVERPB__EVENT__EVENT_TYPE__DELETE)
			printf("DELETE %.*s\n", (int) e->kv->key.len, e->kv->key.data);
		else
			printf("PUT %.*s=%.*s\n", (int) e->kv->key.len, e->kv->key.data,
			       (int) e->kv->value.len, e->kv->value.data);
		fflush(stdout);
		remaining--;
	}
	if (remaining <= 0 && !cancelling) {
		/* done: cancel the watch and end our side of the stream */
		Etcdserverpb__WatchRequest req = ETCDSERVERPB__WATCH_REQUEST__INIT;
		Etcdserverpb__WatchCancelRequest cancel = ETCDSERVERPB__WATCH_CANCEL_REQUEST__INIT;

		cancelling = true;
		cancel.watch_id = watch_id;
		req.request_union_case = ETCDSERVERPB__WATCH_REQUEST__REQUEST_UNION_CANCEL_REQUEST;
		req.cancel_request = &cancel;
		protobuf_c_push_stream_message(requests, &req.base);
		protobuf_c_push_stream_end(requests);
	}
}

static void
keepalive_message(ProtobufCPushStream *s, const ProtobufCMessage *m)
{
	const Etcdserverpb__LeaseKeepAliveResponse *r =
		(const Etcdserverpb__LeaseKeepAliveResponse *) m;

	(void) s;
	printf("ttl %" PRId64 "\n", r->ttl);
	fflush(stdout);
	if (--remaining > 0) {
		/* the next keep-alive: each answer gives the lease its full TTL
		 * again */
		Etcdserverpb__LeaseKeepAliveRequest req = ETCDSERVERPB__LEASE_KEEP_ALIVE_REQUEST__INIT;

		req.id = (int64_t) (intptr_t) s->consumer_data;
		protobuf_c_push_stream_message(requests, &req.base);
	} else {
		cancelling = true;
		protobuf_c_push_stream_end(requests);
	}
}

static ProtobufCPushStream *
new_stream(const ProtobufCMessageDescriptor *d,
	   void (*message)(ProtobufCPushStream *, const ProtobufCMessage *))
{
	ProtobufCPushStream *s = protobuf_c_push_stream_alloc(d, NULL);

	if (s == NULL) {
		fprintf(stderr, "etcd-client: out of memory\n");
		exit(1);
	}
	s->message = message;
	s->end = stream_end;
	s->error = stream_error;
	return s;
}

/* ---- commands ---- */

static void
usage(void)
{
	fprintf(stderr,
		"usage: etcd-client [-h HOST] [-p PORT] COMMAND\n"
		"  put KEY VALUE [LEASE_ID] | get KEY [--prefix] | del KEY [--prefix]\n"
		"  lease-grant TTL | keepalive LEASE_ID [N] | watch KEY [--prefix] [N]\n");
	exit(2);
}

static void
run(const char *cmd, int argc, char **argv)
{
	ProtobufCAsyncSvc *kv = protobuf_c_grpc2_client_get_service(
		client, &etcdserverpb__kv__svc_descriptor);
	ProtobufCAsyncSvc *watch = protobuf_c_grpc2_client_get_service(
		client, &etcdserverpb__watch__svc_descriptor);
	ProtobufCAsyncSvc *lease = protobuf_c_grpc2_client_get_service(
		client, &etcdserverpb__lease__svc_descriptor);
	bool prefix = argc > 1 && strcmp(argv[argc - 1], "--prefix") == 0;

	if (strcmp(cmd, "put") == 0 && (argc == 2 || argc == 3)) {
		Etcdserverpb__PutRequest req = ETCDSERVERPB__PUT_REQUEST__INIT;

		req.key = bin(argv[0]);
		req.value = bin(argv[1]);
		req.lease = argc == 3 ? atoll(argv[2]) : 0;
		etcdserverpb__kv__async_svc__put(kv, &req, on_put, NULL);
	} else if (strcmp(cmd, "get") == 0 && argc >= 1 && argc <= 2) {
		Etcdserverpb__RangeRequest req = ETCDSERVERPB__RANGE_REQUEST__INIT;

		req.key = bin(argv[0]);
		if (prefix) {
			req.range_end = prefix_end(argv[0]);
		}
		etcdserverpb__kv__async_svc__range(kv, &req, on_range, NULL);
	} else if (strcmp(cmd, "del") == 0 && argc >= 1 && argc <= 2) {
		Etcdserverpb__DeleteRangeRequest req = ETCDSERVERPB__DELETE_RANGE_REQUEST__INIT;

		req.key = bin(argv[0]);
		if (prefix)
			req.range_end = prefix_end(argv[0]);
		etcdserverpb__kv__async_svc__delete_range(kv, &req, on_delete, NULL);
	} else if (strcmp(cmd, "lease-grant") == 0 && argc == 1) {
		Etcdserverpb__LeaseGrantRequest req = ETCDSERVERPB__LEASE_GRANT_REQUEST__INIT;

		req.ttl = atoll(argv[0]);
		etcdserverpb__lease__async_svc__lease_grant(lease, &req, on_grant, NULL);
	} else if (strcmp(cmd, "keepalive") == 0 && (argc == 1 || argc == 2)) {
		Etcdserverpb__LeaseKeepAliveRequest req = ETCDSERVERPB__LEASE_KEEP_ALIVE_REQUEST__INIT;
		ProtobufCPushStream *responses = new_stream(
			&etcdserverpb__lease_keep_alive_response__descriptor, keepalive_message);

		remaining = argc == 2 ? atoi(argv[1]) : 3;
		requests = protobuf_c_push_stream_alloc(
			&etcdserverpb__lease_keep_alive_request__descriptor, NULL);
		responses->consumer_data = (void *) (intptr_t) atoll(argv[0]);
		etcdserverpb__lease__async_svc__lease_keep_alive(lease, requests, responses);
		req.id = atoll(argv[0]);
		protobuf_c_push_stream_message(requests, &req.base);
	} else if (strcmp(cmd, "watch") == 0 && argc >= 1) {
		Etcdserverpb__WatchRequest req = ETCDSERVERPB__WATCH_REQUEST__INIT;
		Etcdserverpb__WatchCreateRequest create = ETCDSERVERPB__WATCH_CREATE_REQUEST__INIT;
		ProtobufCPushStream *responses = new_stream(
			&etcdserverpb__watch_response__descriptor, watch_message);
		int n = argc - 1;		/* the optional arguments after the key */

		remaining = 1;
		if (n >= 1 && strcmp(argv[argc - 1], "--prefix") != 0)
			remaining = atoi(argv[argc - 1]);
		prefix = false;
		for (int i = 1; i < argc; i++)
			prefix |= strcmp(argv[i], "--prefix") == 0;
		create.key = bin(argv[0]);
		if (prefix)
			create.range_end = prefix_end(argv[0]);
		requests = protobuf_c_push_stream_alloc(
			&etcdserverpb__watch_request__descriptor, NULL);
		etcdserverpb__watch__async_svc__watch(watch, requests, responses);
		req.request_union_case = ETCDSERVERPB__WATCH_REQUEST__REQUEST_UNION_CREATE_REQUEST;
		req.create_request = &create;
		protobuf_c_push_stream_message(requests, &req.base);
	} else {
		usage();
	}
}

int
main(int argc, char **argv)
{
	ProtobufCGrpc2ClientOptions o = PROTOBUF_C_GRPC2_CLIENT_OPTIONS_INIT;
	ProtobufCGrpc2PollOptions po = PROTOBUF_C_GRPC2_POLL_OPTIONS_INIT;
	const char *host = "127.0.0.1";
	unsigned port = 2379;

	while (argc > 2 && argv[1][0] == '-' && argv[1][1] != '\0' && argv[1][2] == '\0') {
		if (argv[1][1] == 'p')
			port = (unsigned) atoi(argv[2]);
		else if (argv[1][1] == 'h')
			host = argv[2];
		else
			usage();
		argc -= 2;
		argv += 2;
	}
	if (argc < 2)
		usage();
	loop = protobuf_c_grpc2_poll_loop_new();
	po.loop = loop;
	io = protobuf_c_grpc2_io_system_new_poll(&po);
	io->ref(io);			/* ours, to post with */
	o.host = host;
	o.port = port;
	o.io = io;
	client = protobuf_c_grpc2_client_new(&o);
	if (client == NULL)
		return 1;
	run(argv[1], argc - 2, argv + 2);
	protobuf_c_grpc2_poll_loop_run(loop);
	io->destroy(io);
	protobuf_c_grpc2_poll_loop_run_once(loop, 0);
	protobuf_c_grpc2_poll_loop_close(loop);
	return failed;
}
