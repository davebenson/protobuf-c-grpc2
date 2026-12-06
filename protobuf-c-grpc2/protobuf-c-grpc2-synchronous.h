/*
 * protobuf-c-grpc2: calls that wait, for programs (or threads) that would
 * rather not work with callbacks. See also THREADS.md.
 */
#ifndef PROTOBUF_C_GRPC2_SYNCHRONOUS_H
#define PROTOBUF_C_GRPC2_SYNCHRONOUS_H

#include "protobuf-c-grpc2.h"

#ifdef __cplusplus
extern "C" {
#endif

/*
 * The protobuf_c_grpc2_sync_*() calls wait for their answers. They take a
 * client's service handle, or the `service` of a ProtobufCGrpc2ClientCaller
 * (whose timeout applies, and whose status callback is called, before the call
 * returns), of either of two sorts of client:
 *
 *  - a ProtobufCGrpc2SyncClient, which has no loop thread: threads that are
 *    waiting take turns running its loop. So nothing at all happens while no
 *    thread is in one of these calls: pings go unanswered, and a lost
 *    connection goes unnoticed until the next call.
 *  - a `thread_safe` client whose loop runs on another thread, which the
 *    waiting thread leaves to it. On the loop thread itself, where waiting
 *    would deadlock, the calls fail with FAILED_PRECONDITION; so they do for
 *    a client that is not `thread_safe`.
 *
 * Callbacks that run with the loop (on_call_done, a caller's status) run on
 * whichever thread is running it, and must not make one of these calls.
 */

/** A client for programs that only make calls that wait. */
typedef struct ProtobufCGrpc2SyncClient ProtobufCGrpc2SyncClient;

/**
 * `options` are those of protobuf_c_grpc2_client_new() (`thread_safe` is
 * implied). Its I/O system must have `run_once`, `post` and `ref` (the poll and
 * epoll adapters do), and nothing else may run that system's loop. Returns
 * NULL on failure.
 */
ProtobufCGrpc2SyncClient *protobuf_c_grpc2_sync_client_new(
	const ProtobufCGrpc2ClientOptions *options);

/** A service handle, as protobuf_c_grpc2_client_get_service(). It is for the
 *  protobuf_c_grpc2_sync_*() calls, from any thread. */
ProtobufCService *protobuf_c_grpc2_sync_client_get_service(
	ProtobufCGrpc2SyncClient *client,
	const ProtobufCServiceDescriptor *descriptor);

/** Free the client, closing its connection. No other thread may be in a call
 *  of this client, or start one, from the moment this is called. */
void protobuf_c_grpc2_sync_client_free(ProtobufCGrpc2SyncClient *client);

/** The outcome of a call with one response. */
typedef struct ProtobufCGrpc2SyncCallResult {
	/** `code` is PROTOBUF_C_ERROR_OK if the call succeeded. */
	ProtobufCError error;
	ProtobufCMessage *response;	/* NULL unless it succeeded */
} ProtobufCGrpc2SyncCallResult;

/** Free the message of the error and the response; the result may be cleared
 *  again. */
void protobuf_c_grpc2_sync_call_result_clear(
	ProtobufCGrpc2SyncCallResult *result);

/**
 * Make a unary call and wait for it. A method of another kind, an index out of
 * range or a request of the wrong type gives INVALID_ARGUMENT.
 *
 * Free the result with protobuf_c_grpc2_sync_call_result_clear(). The
 * response is a single allocation (protobuf_c_message_copy_contiguous()), so
 * do not free parts of it or pass it to protobuf_c_message_free_unpacked().
 *
 * With a loop on another thread, that loop must be kept running while any
 * thread waits: it is the loop that enforces timeouts.
 */
ProtobufCGrpc2SyncCallResult protobuf_c_grpc2_sync_call(
	ProtobufCService *service, unsigned method_index,
	const ProtobufCMessage *input);

/**
 * Call a server-streaming method and read the responses from the stream
 * returned: protobuf_c_pull_stream_get_message() waits, and so never says
 * BLOCKED. PROTOBUF_C_PULL_END means that the call succeeded; a failure of any
 * kind, one to start the call included, is PROTOBUF_C_PULL_ERROR. Release
 * messages with protobuf_c_pull_stream_free_message() (each is one
 * allocation).
 *
 * protobuf_c_pull_stream_close() the stream when done with it: before END or
 * ERROR, that cancels the call. Close it before freeing its client. Use one
 * stream from one thread at a time.
 *
 * NULL is returned only if there is no memory.
 */
ProtobufCPullStream *protobuf_c_grpc2_sync_call_streaming_output(
	ProtobufCService *service, unsigned method_index,
	const ProtobufCMessage *input);

/*
 * Streams of requests
 *
 * The two calls below take the requests from a pull stream of yours, which the
 * library reads, only on your threads, and closes, exactly once, whatever
 * becomes of the call (also if the call is refused). It sets the stream's
 * `ready`, which, unlike the rest of a stream, may be called from any thread:
 * call it only after get_message() has said BLOCKED, and, from another thread,
 * never at the same time as `producer_destroy` or after it (hold a lock of your
 * own around both).
 *
 * The next request is taken only when there is room to send it. The call is
 * half-closed only on END. On ERROR it is cancelled, so that the server cannot
 * take a part for the whole, and the call ends with your error. If the call is
 * over first, the stream is closed before END: its producer_destroy tells.
 */

/**
 * Call a client-streaming method: send `requests`, and wait for the response.
 * A request stream that says BLOCKED is waited for, until its ready() (which
 * some other thread must then call) or the end of the call.
 */
ProtobufCGrpc2SyncCallResult protobuf_c_grpc2_sync_call_streaming_input(
	ProtobufCService *service, unsigned method_index,
	ProtobufCPullStream *requests);

/**
 * Call a bidirectional method. The stream returned is as for
 * _call_streaming_output(), and requests are read, and sent, only while a
 * thread is in its get_message() (on that thread). So to wait for a response
 * before the next request, have `requests` say BLOCKED, and once you have it,
 * call ready() before asking for more. Closing the stream returned closes
 * `requests`, if that has not happened already.
 */
ProtobufCPullStream *protobuf_c_grpc2_sync_call_streaming(
	ProtobufCService *service, unsigned method_index,
	ProtobufCPullStream *requests);

#ifdef __cplusplus
}
#endif

#endif /* PROTOBUF_C_GRPC2_SYNCHRONOUS_H */
