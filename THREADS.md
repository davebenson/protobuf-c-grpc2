# Threads

The library is single-threaded: everything is done from the thread that runs
the event loop. A client can opt out of that for its calls. With
`ProtobufCGrpc2ClientOptions.thread_safe` set, a service handle obtained from
`protobuf_c_grpc2_client_get_service()` may be invoked from any thread:

    o.thread_safe = true;
    client = protobuf_c_grpc2_client_new(&o);       /* on the loop's thread */
    svc = protobuf_c_grpc2_client_get_service(client, &example__greeter__descriptor);
    ...
    /* from any thread */
    example__greeter__say_hello(svc, &req, on_reply, data);

The thread that creates the client is taken to be the loop thread. A call made
from there goes straight through. A call from another thread packs the request
(so the message may be freed or reused as soon as the call returns), posts it
to the loop with the I/O system's `post` function, which wakes the loop, and
returns; the loop starts the call. A request stream is ready to be written as
soon as the call returns, and what is written is queued behind the call. Its
`cancel`, if you set one, is called on the loop thread, possibly while you are
writing, so it should do no more than set an atomic flag. Everything the client
reports, namely closures, `on_call_done` and the messages of streams, is
delivered on the loop thread. Failures to start a call arrive through the
closure or the response stream, as always.

`protobuf_c_grpc2_client_new()`, `_get_service()`, `_free()` and
`_service_set_timeout_ms()` stay on the loop thread; stop the other threads
before freeing the client. The I/O system must have a `post` function (the uv,
poll, uring and GLib adapters do; the dispatch adapter cannot, because a
`ProtobufCRPCDispatch` cannot be woken from another thread), or
`protobuf_c_grpc2_client_new()` fails. Posted calls do not keep the loop
running, so keep it alive as you would to wait for a network event. A
connection accepts only a limited number of concurrent calls (the server's
`MAX_CONCURRENT_STREAMS`); calls beyond that fail with `UNAVAILABLE` rather
than wait, so many threads should bound what they have in flight.

## Waiting for a call

`protobuf_c_grpc2_sync_call()` makes a unary call and waits for it. It works
with either of two sorts of client:

* A `ProtobufCGrpc2SyncClient` (`protobuf_c_grpc2_sync_client_new()`) has no
  loop thread: threads that are waiting take turns running its loop, and a
  program with one thread simply runs it while it waits. So nothing happens
  while no thread is in a call: pings go unanswered, and a lost connection goes
  unnoticed until the next call. It needs the `poll` or `epoll` adapter, and
  nothing else may run the loop it is given.
* A `thread_safe` client whose loop runs on another thread, from any thread but
  that one.


    ProtobufCGrpc2SyncCallResult r =
        protobuf_c_grpc2_sync_call(svc, 0 /* method index */, &req.base);
    if (r.error.code == PROTOBUF_C_ERROR_OK)
        use((Example__HelloReply *) r.response);
    else
        fprintf(stderr, "%s: %s\n",
                protobuf_c_grpc2_status_name(r.error.code),
                r.error.message ? r.error.message : "");
    protobuf_c_grpc2_sync_call_result_clear(&r);

The response is a copy in one allocation, freed by `clear`: do not free parts
of it, or give it to
`protobuf_c_message_free_unpacked()`. The service may be the `service` of a
`ProtobufCGrpc2ClientCaller`, to set a timeout for the call.

On the loop thread, where waiting would deadlock, or with any other client, it
returns `FAILED_PRECONDITION` at once. `protobuf_c_grpc2_client_free()` ends the calls being waited for
with `UNAVAILABLE`, but with a loop thread **that loop must keep running** while
any thread waits:
it is the loop that sends the call and enforces its timeout, so a loop that has
stopped (or returned, having nothing to wait for) leaves the thread waiting for
ever. As elsewhere, no new calls may be made on a client being freed.

There is a call for each of the other kinds of method:

| method           | function                                    | takes, gives          |
|------------------|---------------------------------------------|-----------------------|
| server streaming | `protobuf_c_grpc2_sync_call_streaming_output` | message, pull stream  |
| client streaming | `protobuf_c_grpc2_sync_call_streaming_input`  | pull stream, result   |
| bidirectional    | `protobuf_c_grpc2_sync_call_streaming`        | pull stream, pull stream |

Responses are read with `protobuf_c_pull_stream_get_message()`, which waits.
Requests come from a pull stream of yours, read only on your threads and only
as fast as they can be sent. For a bidirectional call that means while you are
reading responses. `protobuf-c-grpc2-synchronous.h` has the details.

## Answering from other threads

A server can do the same for its answers. With
`ProtobufCGrpc2ServerOptions.thread_safe` set (and an I/O system with `post`),
handlers are still invoked on the loop thread, but the response closure they
are given may be called from any thread, so a handler can pass the request to a
thread pool and answer from there:

    o.thread_safe = true;
    ...
    /* in the handler (loop thread): queue_job(req_copy, closure, closure_data); */
    /* in a worker thread: */
    closure(&reply, NULL, closure_data);   /* packed, posted, sent there */
    /* or, for a method with a response stream: */
    protobuf_c_push_stream_message(responses, &reply.base);
    protobuf_c_push_stream_end(responses);

A response given from another thread is copied, so the message may go as soon
as the call returns. A closure is called once, and a response stream is finished
once; calls on one must not overlap. Both stay usable if the connection or the
server is freed in the meantime (what is written is dropped), and the I/O system
is kept until the last has been finished: a handler that parks one for ever
keeps the I/O system alive. A response stream's `cancel` is called on the loop
thread, possibly while another thread is writing, so it should do no more than
set an atomic flag.

## Running RPC in a thread you can ignore

Most programs would rather not run an event loop at all. With the thread-safe
options, gRPC can live in one background thread that the rest of the program
treats as a handle, as `examples/background-rpc.c` does:

    main()                          RPC thread
    ------                          ----------
    latch_init(&ready);
    pthread_create(rpc_thread_main) loop = protobuf_c_grpc2_poll_loop_new();
    latch_wait(&ready);             io   = protobuf_c_grpc2_io_system_new_poll(&poll_options);
                                    sts  = ..._secure_transport_system_new_openssl(&ssl_options);
                                    server = protobuf_c_grpc2_server_new(&so);  /* thread_safe */
                                    client = protobuf_c_grpc2_client_new(&co);  /* thread_safe */
                                    latch_signal(&ready);
    ...any number of threads call   protobuf_c_grpc2_poll_loop_run(loop);
    the client's service handle...
    io->post(io, shutdown, ...);    /* shutdown() frees the client and server */
    pthread_join(rpc_thread);

The thread that creates the client and the server must be the one that runs
the loop, which is why they are created in the RPC thread and not in `main()`;
the latch (a semaphore would do) is how `main()` knows the handle is usable.
Callers wait for a reply by having their closure hand the result to a mutex and
condition variable (the closure runs on the RPC thread). To stop, post a
function to the loop with the I/O system's `post`, which is safe from any
thread: it frees the client and the server, the loop has nothing left to wait
for and returns, and `main()` joins the thread. The example is built (and run
as a test) with the poll adapter, so it needs nothing but this library; any
adapter whose I/O system has `post` works the same way. Give it a certificate
and key to run the same thing over TLS.
