/* A minimal client of Stress.Lookup: one lookup, its records printed. */
#include <stdio.h>
#include <stdlib.h>

#include <protobuf-c-grpc2/protobuf-c-grpc2.h>
#include <protobuf-c-grpc2/protobuf-c-grpc2-epoll.h>

#include "stress.pb-c.h"

static ProtobufCGrpc2EpollLoop *loop;
static int status = 1;

static void
on_address(const Stress__Address *a, void *closure_data)
{
	(void) closure_data;
	if (a != NULL)
		printf("%s %s, %s, %s %s %s, %s\n", a->first_name, a->last_name,
		       a->street, a->city, a->state, a->zip, a->phone);
}

static void
on_done(const ProtobufCMethodDescriptor *method,
	const ProtobufCGrpc2CallStatus *call_status, void *user_data)
{
	ProtobufCGrpc2Status code = call_status->code;
	const char *message = call_status->message;

	(void) method;
	(void) user_data;
	if (code != PROTOBUF_C_GRPC2_OK)
		fprintf(stderr, "lookup failed: %s\n", message ? message : "");
	status = code != PROTOBUF_C_GRPC2_OK;
	protobuf_c_grpc2_epoll_loop_stop(loop);
}

int
main(int argc, char **argv)
{
	ProtobufCGrpc2EpollOptions po = PROTOBUF_C_GRPC2_EPOLL_OPTIONS_INIT;
	ProtobufCGrpc2ClientOptions o = PROTOBUF_C_GRPC2_CLIENT_OPTIONS_INIT;
	ProtobufCGrpc2Client *client;
	ProtobufCService *service;
	Stress__Query q = STRESS__QUERY__INIT;

	if (argc != 4) {
		fprintf(stderr, "usage: %s PORT FIRST LAST\n", argv[0]);
		return 2;
	}
	loop = protobuf_c_grpc2_epoll_loop_new();
	po.loop = loop;
	o.io = protobuf_c_grpc2_io_system_new_epoll(&po);
	o.host = "127.0.0.1";
	o.port = (unsigned) atoi(argv[1]);
	o.on_call_done = on_done;
	client = protobuf_c_grpc2_client_new(&o);
	if (client == NULL)
		return 1;
	service = protobuf_c_grpc2_client_get_service(client,
						      &stress__stress__descriptor);
	q.first_name = argv[2];
	q.last_name = argv[3];
	stress__stress__lookup(service, &q, on_address, NULL);
	protobuf_c_grpc2_epoll_loop_run(loop);
	protobuf_c_grpc2_client_free(client);
	return status;
}
