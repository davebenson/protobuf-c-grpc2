# protobuf-c-grpc2

gRPC over HTTP/2 for protobuf-c, built on [nghttp2 version 2][ng2]
(`libnghttp2v2`).

Servers and clients are created from an options struct that names pluggable
event-loop and TLS components, so the core has no dependency on any particular event
loop or TLS library. Unary calls and all three streaming modes are
supported.

## Requirements

* **protobuf-c with streaming support** (the `ProtobufCService::invoke`
  streaming extensions and `protoc-gen-c` method flags). This is not yet in
  a protobuf-c release; it is on the `streaming-support` branch of
  <https://github.com/davebenson/protobuf-c>.
* **nghttp2 version 2** (`libnghttp2v2`, pkg-config `libnghttp2v2`).
* **protobuf-c-text-formats** (`libprotobuf-c-text-formats`), for base64
  (basic authentication) and, in the OAuth library, JSON.
* Optionally libuv, OpenSSL or GnuTLS, for the adapters below.

The libraries build against *installed* copies of these, so this package can
be released and packaged separately from protobuf-c itself.

It builds up to ten libraries, each with its own pkg-config file and headers, so
distributions can split it into separate packages:

| library                     | needs            | provides |
|-----------------------------|------------------|----------|
| `protobuf-c-grpc2`          | protobuf-c, nghttp2-v2, protobuf-c-text-formats | the HTTP/2+gRPC engine, servers and clients, and the plugin interfaces (no event loop or TLS) |
| `protobuf-c-grpc2-uv`       | libuv            | a libuv I/O system |
| `protobuf-c-grpc2-poll`     | POSIX            | a small poll(2) event loop and I/O system, for programs without an event loop of their own |
| `protobuf-c-grpc2-password` | crypt_r(3) and/or libsodium | password checkers for basic authentication (bcrypt via crypt, argon2/scrypt via libsodium) |
| `protobuf-c-grpc2-oauth`    | protobuf-c with its JSON reader; libcurl (for its transport) | OAuth 2.0 client credentials: the client-credentials and refresh-token grants, with token caching and renewal |
| `protobuf-c-grpc2-uring`    | Linux 5.6+, liburing | an io_uring event loop and I/O system, for programs without an event loop of their own |
| `protobuf-c-grpc2-dispatch` | protobuf-c-rpc (with prepare functions) | an I/O system on protobuf-c-rpc's `ProtobufCRPCDispatch`, to share a main-loop with protobuf-c-rpc services |
| `protobuf-c-grpc2-glib`     | GLib >= 2.36, GIO | an I/O system on a `GMainContext`, to run gRPC from a GLib or GTK main-loop |
| `protobuf-c-grpc2-openssl`  | OpenSSL          | an OpenSSL secure transport |
| `protobuf-c-grpc2-gnutls`   | GnuTLS           | a GnuTLS secure transport |

`--without-uv` / `--without-poll` / `--without-uring` / `--without-password` / `--without-oauth` / `--without-dispatch` / `--without-glib` /
`--without-openssl` / `--without-gnutls` (or `-DWITH_UV=OFF` / `-DWITH_POLL=OFF` /
`-DWITH_URING=OFF` / `-DWITH_PASSWORD=OFF` / `-DWITH_OAUTH=OFF` / `-DWITH_DISPATCH=OFF` / `-DWITH_GLIB=OFF` / `-DWITH_OPENSSL=OFF` / `-DWITH_GNUTLS=OFF`) skip an adapter; they are otherwise built when found.

## Building

    autoreconf -i && ./configure && make && make check
    # or
    cmake -S . -B build && cmake --build build && ctest --test-dir build

Tests and examples need `protoc` and an installed `protoc-gen-c`
(`--with-protoc`, `--with-protoc-gen-c` select them).

## Options structs

Servers and clients are configured with one options struct each, passed to
one constructor. Initialise it with the `*_INIT` macro, which sets
`struct_size` (it must be the first thing set: the library reads only that
many bytes, so a program built against an older version of a struct keeps
working when fields are added), then set what you need and leave the rest
zero.

The constructors of the adapters (`protobuf_c_grpc2_io_system_new_uv()`,
`_poll()`, `_uring()`, `_glib()`, `_dispatch()` and
`protobuf_c_grpc2_secure_transport_system_new_openssl()` / `_gnutls()`) take
options structs in the same way (`ProtobufCGrpc2UvOptions`,
`ProtobufCGrpc2PollOptions`, ... with `PROTOBUF_C_GRPC2_*_OPTIONS_INIT`). Those
for libuv, GLib and the dispatch accept NULL, or a NULL loop, context or
dispatch, for the default one.

## Building a server

    ProtobufCService *services[] = { &my_service.base };
    ProtobufCGrpc2ServerOptions o = PROTOBUF_C_GRPC2_SERVER_OPTIONS_INIT;
    o.services = services;
    o.n_services = 1;
    ProtobufCGrpc2UvOptions uv = PROTOBUF_C_GRPC2_UV_OPTIONS_INIT;
    uv.loop = loop;
    o.io = protobuf_c_grpc2_io_system_new_uv(&uv);                        /* -uv */
    ProtobufCGrpc2OpensslOptions ssl = PROTOBUF_C_GRPC2_OPENSSL_OPTIONS_INIT;
    ssl.ctx = ssl_ctx;
    o.secure_transport =                                          /* optional TLS */
        protobuf_c_grpc2_secure_transport_system_new_openssl(&ssl);      /* -openssl */
    ProtobufCGrpc2Server *server = protobuf_c_grpc2_server_new(&o);
    protobuf_c_grpc2_server_listen(server, "0.0.0.0", 50051);
    /* ... run the loop ...; then: */
    protobuf_c_grpc2_server_free(server);

Every adapter's constructor takes an options struct of its own, like the ones
above, so that fields can be added later without breaking callers.

Without `secure_transport` connections are cleartext HTTP/2 (h2c), which is
what you want behind a TLS-terminating load balancer. With it, TLS is
required and ALPN must negotiate `h2`. On success the server takes its own
references to `io` and `secure_transport` (so either can be shared with other
servers and clients); if `protobuf_c_grpc2_server_new()` fails it takes
nothing.

`io` and `secure_transport` are the interfaces in `protobuf-c-grpc2-io.h`: a
`ProtobufCGrpc2IoSystem` (TCP listen, connect and streams, timers, and a hook
that runs before the loop blocks) and a `ProtobufCGrpc2SecureTransportSystem`
(a sans-I/O, BIO-style TLS session). The adapter libraries provide libuv,
poll(2), protobuf-c-rpc dispatch and OpenSSL and GnuTLS versions; implement the interfaces to support another event loop or
TLS library. The core never sees libuv, OpenSSL or GnuTLS.

### TLS with OpenSSL

`protobuf-c-grpc2-openssl.h` makes a secure transport system from an
`SSL_CTX` (given in a `ProtobufCGrpc2OpensslOptions`). It works with any I/O system (it uses memory BIOs, never sockets):

    SSL_CTX *ctx = SSL_CTX_new(TLS_server_method());          /* a server */
    SSL_CTX_use_certificate_chain_file(ctx, "cert.pem");
    SSL_CTX_use_PrivateKey_file(ctx, "key.pem", SSL_FILETYPE_PEM);
    ProtobufCGrpc2OpensslOptions ssl = PROTOBUF_C_GRPC2_OPENSSL_OPTIONS_INIT;
    ssl.ctx = ctx;
    o.secure_transport = protobuf_c_grpc2_secure_transport_system_new_openssl(&ssl);
    SSL_CTX_free(ctx);                                        /* it keeps its own reference */

    SSL_CTX *cctx = SSL_CTX_new(TLS_client_method());         /* a client */
    SSL_CTX_set_default_verify_paths(cctx);                   /* or load_verify_locations */
    SSL_CTX_set_verify(cctx, SSL_VERIFY_PEER, NULL);
    ssl.ctx = cctx;
    co.secure_transport = protobuf_c_grpc2_secure_transport_system_new_openssl(&ssl);
    SSL_CTX_free(cctx);

Configure certificates, keys, trust roots, verification and the protocol
versions on the context as usual. The system takes its own reference to the
context, so you may free yours; it modifies the context in two ways: it
installs an ALPN callback that accepts `h2` (replacing any you set), and it
raises the minimum protocol version to TLS 1.2 if it was lower, as gRPC
requires. Client sessions offer only `h2`, and verify the server (against the
client's `server_name`, by default its `host`) when the context has
`SSL_VERIFY_PEER` set. The system is created floating: the first server or
client to take it claims the creation reference, and further ones share it.

### TLS with GnuTLS

`protobuf-c-grpc2-gnutls.h` is the same thing for GnuTLS. Either adapter
works with any I/O system, and a server and a client in one program may use
different ones:

    gnutls_certificate_credentials_t cred;
    gnutls_certificate_allocate_credentials(&cred);
    gnutls_certificate_set_x509_key_file(cred, "cert.pem", "key.pem",
                                         GNUTLS_X509_FMT_PEM);   /* a server */
    gnutls_certificate_set_x509_system_trust(cred);              /* a client */
    ProtobufCGrpc2GnutlsOptions to = PROTOBUF_C_GRPC2_GNUTLS_OPTIONS_INIT;
    to.credentials = cred;
    o.secure_transport = protobuf_c_grpc2_secure_transport_system_new_gnutls(&to);

Two differences from the OpenSSL adapter. GnuTLS credentials are not
reference counted, so the system takes *ownership* of `credentials` (and frees
them with its last reference, also if creating the system fails); make
credentials for each system. And a client always verifies the server's
certificate chain and name, so it needs trust roots in its credentials; there
is no way to switch verification off. Like the other options structs it has a
`struct_size`, so options can be added later. `policy` is a GnuTLS priority
string (protocol versions, ciphers), which most programs leave NULL for
"NORMAL" limited to TLS 1.2 and later, as gRPC requires; `client_auth` and
`peer_identity` are for mutual TLS, below.

### Mutual TLS and peer identity

Both TLS adapters can make a server ask its clients for a certificate, and
tell the core who the other end proved to be. Set `client_auth` in the options
to `PROTOBUF_C_GRPC2_CLIENT_AUTH_REQUIRED` (clients without a valid
certificate are refused during the handshake) or `_OPTIONAL` (clients without
one are let in anonymously; one with a bad certificate is not). The
certificate must chain to the trust roots you configured: on the `SSL_CTX` for
OpenSSL (`SSL_CTX_load_verify_locations()` or its store), in the credentials
for GnuTLS (`gnutls_certificate_set_x509_trust_file()`). A client presents the
certificate and key that its context or credentials hold, when asked:

    /* server (OpenSSL): trust the CA that signs client certificates */
    SSL_CTX_load_verify_locations(ctx, "clients-ca.pem", NULL);
    SSL_CTX_set_client_CA_list(ctx, SSL_load_client_CA_file("clients-ca.pem"));
    ssl.client_auth = PROTOBUF_C_GRPC2_CLIENT_AUTH_REQUIRED;
    /* client (OpenSSL): SSL_CTX_use_certificate_chain_file(), _use_PrivateKey_file() */

The identity of a verified peer certificate is what `peer_identity` selects
(`ProtobufCGrpc2PeerIdentity`): by default the first URI subject alternative
name (a SPIFFE ID, say), else the first DNS name, else the first e-mail
address, else the common name; or `_SUBJECT`, the subject's distinguished
name; or `_FINGERPRINT`, the certificate's SHA-256 in hex, for pinning. A
certificate that did not verify gives no identity. On the server it reaches
the authenticator as `ProtobufCGrpc2CallInfo::peer` (NULL for cleartext
connections and anonymous clients), which can accept or refuse the call and
return it as the principal that handlers read with
`protobuf_c_grpc2_current_call_principal()`; a client's secure transport
reports its server's identity the same way (through the transport's
`peer_identity`, which the core does not otherwise use). A custom TLS
transport supports this with the optional `peer_identity` member of its
session vtable.

### Without an event loop: the poll adapter

`protobuf-c-grpc2-poll.h` provides a single-threaded loop that you run
yourself. The loop is separate from the I/O systems on it, so a server and a
client can share one:

    ProtobufCGrpc2PollLoop *loop = protobuf_c_grpc2_poll_loop_new();
    ProtobufCGrpc2PollOptions po = PROTOBUF_C_GRPC2_POLL_OPTIONS_INIT;
    po.loop = loop;
    o.io = protobuf_c_grpc2_io_system_new_poll(&po);
    ...
    protobuf_c_grpc2_poll_loop_run(loop);   /* until idle or _stop(loop) */

`protobuf_c_grpc2_poll_loop_run_once(loop, timeout_ms)` runs one iteration, to
drive the loop from another one, and `protobuf_c_grpc2_poll_loop_close()` frees
it (failing if anything created on it is still alive). Host names given to
`connect` are resolved with a blocking `getaddrinfo()`; numeric addresses
never block. `poll(2)` is linear in the number of descriptors, which is fine
for thousands of connections but not for far more.

### On io_uring: the uring adapter

`protobuf-c-grpc2-uring.h` is the same kind of loop as the poll adapter (you
run it yourself, and a server and a client can share it) on Linux's io_uring,
through liburing. Accepting, connecting and receiving are ring operations, and
what an iteration of the loop queues is submitted with a single system call, so
the cost per connection does not grow with the number of connections the way
`poll(2)`'s does. It needs Linux 5.6 or later:

    ProtobufCGrpc2UringLoop *loop = protobuf_c_grpc2_uring_loop_new(NULL);
    if (loop == NULL)
        ...                 /* no io_uring (too old, or blocked: Docker's
                               default seccomp profile does): use poll */
    ProtobufCGrpc2UringOptions uo = PROTOBUF_C_GRPC2_URING_OPTIONS_INIT;
    uo.loop = loop;
    o.io = protobuf_c_grpc2_io_system_new_uring(&uo);
    ...
    protobuf_c_grpc2_uring_loop_run(loop);

`_run_once()`, `_stop()` and `_close()` are as for the poll adapter, and the I/O
system has `post`, so it serves thread safe clients and servers. Output is sent
with `send(2)` straight away, and only what the socket will not take is
handed to the ring. Host names given to `connect` are resolved with a blocking
`getaddrinfo()`, as with the poll adapter.

### With protobuf-c-rpc: the dispatch adapter

A program that already runs `protobuf-c-rpc` services has a
`ProtobufCRPCDispatch`; `protobuf-c-grpc2-dispatch.h` puts gRPC servers and
clients on the same one, so a single main-loop serves both:

    ProtobufCGrpc2DispatchOptions dopt = PROTOBUF_C_GRPC2_DISPATCH_OPTIONS_INIT;
    ProtobufCRPCDispatch *d = protobuf_c_rpc_dispatch_default();
    dopt.dispatch = d;                                   /* NULL: the default */
    o.io = protobuf_c_grpc2_io_system_new_dispatch(&dopt);
    ...
    for (;;)
      protobuf_c_rpc_dispatch_run(d);

The dispatch is not owned by the I/O system and must outlive it. It needs a
protobuf-c-rpc with *prepare functions* (`protobuf_c_rpc_dispatch_add_prepare()`),
which is where the core sends the output that callbacks have produced, right
before the dispatch waits. A program that drives the dispatch from its own
loop through `protobuf_c_rpc_dispatch_dispatch()` gets them at the end of each
dispatch, and should call `protobuf_c_rpc_dispatch_run_prepares()` once before
its first wait. Like the poll adapter it resolves host names with a blocking
`getaddrinfo()`.

### With GLib: the GLib adapter

`protobuf-c-grpc2-glib.h` runs servers and clients on a `GMainContext`, so a
GLib or GTK program serves and calls gRPC from its ordinary main-loop:

    ProtobufCGrpc2GlibOptions gopt = PROTOBUF_C_GRPC2_GLIB_OPTIONS_INIT;
    gopt.context = NULL;                                /* the default context */
    o.io = protobuf_c_grpc2_io_system_new_glib(&gopt);
    ...
    g_main_loop_run(loop);

Sockets are `GSource`s with their descriptors added by `g_source_add_unix_fd()`,
timers and deferred completions are sources too, and the core's iteration hook
is a source whose `prepare` function runs at the start of every iteration. All
callbacks arrive from the thread that iterates the context, never from inside a
call into the library, and the I/O system, servers and clients must only be used
from that thread. The I/O system holds a reference to the context. Unlike the
poll and dispatch adapters it resolves host names without blocking: it uses
GIO's `GResolver`, whose lookups run in worker threads and report to the loop
(so the library needs GIO, which comes with GLib).

The tests under `t/` that need an event loop (`endpoints`, `client`, `bulk`)
run once on each backend, through the small shim in `t/loop-backend.h`; the
dispatch adapter is tested both with `protobuf_c_rpc_dispatch_run()` and with
an embedding loop of its own (`dispatch-embed`), and the GLib adapter on a
context of its own that the test iterates step by step.
The endpoint test (a server and a client, with and without TLS) also runs once
per TLS library, through `t/tls-backend.h`, and `t/tls-interop.c` connects the
OpenSSL and GnuTLS adapters to each other in every combination.

## Threads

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
returns; the loop starts the call. For a call with a request stream the
`ProtobufCInputStream` is returned at once, and what is sent on it is queued
behind the call, from any thread. Everything the client reports, namely
closures, `on_call_done` and the messages of streams, is delivered on the loop
thread. Failures to start a call arrive through the closure, as always, since
the caller has already returned.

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

A server can do the same for its answers. With
`ProtobufCGrpc2ServerOptions.thread_safe` set (and an I/O system with `post`),
handlers are still invoked on the loop thread, but the response closure they
are given may be called from any thread, so a handler can pass the request to a
thread pool and answer from there:

    o.thread_safe = true;
    ...
    /* in the handler (loop thread): queue_job(req_copy, closure, closure_data); */
    /* in a worker thread: */
    closure(&reply, closure_data);   /* packed, posted to the loop, sent there */
    closure(NULL, closure_data);     /* for a response stream: the end */

A response given from another thread is copied, so the message may go as soon
as the closure returns. The usual rule about closures holds: the final call
(`NULL`, or the single response of a method without a response stream) is made
once, and the closure is not used after it; calls to one closure must not
overlap. The closure stays usable if the connection or the server is freed in
the meantime (the answer is dropped), and the I/O system is kept until the last
closure has been finished. A handler that parks a closure forever therefore
keeps the I/O system alive.

### Running RPC in a thread you can ignore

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

## Server reflection

`libprotobuf-c-grpc2-reflection` serves `grpc.reflection.v1` (and `v1alpha`), so
that tools such as `grpcurl` can call a server without its `.proto` files:

    #include <protobuf-c-grpc2/protobuf-c-grpc2-reflection.h>

    ProtobufCGrpc2Reflection *r = protobuf_c_grpc2_reflection_new(server);
    /* ... */
    protobuf_c_grpc2_server_free(server);
    protobuf_c_grpc2_reflection_free(r);

`libprotobuf-c-grpc2-descriptors` (`protobuf-c-grpc2-descriptors.h`), which
needs only protobuf-c, builds `descriptor.proto` messages from protobuf-c's
runtime descriptors (`protobuf_c_grpc2_file_descriptor_set_new()` and others). They are
rebuilt from what the generated code keeps, so they match the `.proto` files on
the wire and in JSON, but not in every detail:

- file names and imports are made up: a file for each package and syntax, split
  further only where imports would otherwise be circular;
- oneofs are named `oneof_<first field>`;
- syntax is deduced as proto2 or proto3 (never editions);
- custom options, comments, reserved and extension ranges, extensions and
  declaration order are lost.

Code built with `optimize_for = CODE_SIZE` has no names and cannot be described.
`reflection/` has the sources of the generated files; to remake them:

    cd reflection && protoc -I. -I<protobuf-c prefix>/include \
        --c_out=../protobuf-c-grpc2 grpc2-descriptor.proto grpc2-reflection.proto

## Authentication

`protobuf-c-grpc2-auth.h` has two small plugin interfaces, one for each end,
that need no TLS or loop library. Ready-made implementations of both for
bearer tokens and for HTTP basic authentication follow below.

**Clients** use *call credentials* (`ProtobufCGrpc2CallCredentials`, set as
`credentials` in the client options). Before each call is sent, the client
asks them for the headers to send. They are attached only to TLS
connections: `protobuf_c_grpc2_client_new()` refuses credentials without a
`secure_transport`, unless `allow_insecure_credentials` is set (say, for a
TLS-terminating proxy on the same host).

**Servers** use an *authenticator* (`ProtobufCGrpc2ServerAuth`, set as `auth`
in the server options). It is asked after the method is known and before
anything is parsed or any handler runs. `header_names` lists the request
headers it wants to see (default `authorization`), and `check()` gets them
with the call's `info` (whose `peer` carries the identity of a TLS client that
presented a verified certificate: see "Mutual TLS and peer identity"). A
verdict of `PROTOBUF_C_GRPC2_OK` lets the call through, with an optional
*principal* (a user name, say) that the handler reads with
`protobuf_c_grpc2_current_call_principal()`, valid only during its `invoke`
call. Any other status (`UNAUTHENTICATED`, `PERMISSION_DENIED`...) ends the
call with it and the handler is never invoked.

Both hooks are asynchronous. They answer by calling the `done` function they
are given, either before they return, which is the fast path and costs
nothing extra, or later (after fetching a token, asking another service...),
from the loop thread: use the I/O system's `post` to bring an answer from
another thread back to it. While a server's answer is outstanding, the
request data that arrives is held, with its flow-control credit kept back so
that it never exceeds one window, and replayed when the answer is in; a call's
deadline keeps running meanwhile. A client's call waits for its credentials
in the same way.

Everything a hook is handed (`info`, headers, tokens, passwords) is valid only
until the hook returns: copy what you need to keep. Credentials are secrets:
the library never logs header values, and credential headers are sent with
HPACK's "never index" flag.

To write your own, embed the base struct as the first member of yours and fill
in the function pointers, as for the I/O systems. Credentials implement
`get(self, io, info, done, done_data)` and answer `done(done_data, status,
message, headers, n)`: with the headers to send, or with an error status (say
`UNAVAILABLE` when the token service is down) that fails the call. Here is
where a token is fetched or refreshed.

### Bearer Token Auth

On a client, send `authorization: Bearer <token>` with every call:

    ProtobufCGrpc2BearerCredentialsOptions bc = PROTOBUF_C_GRPC2_BEARER_CREDENTIALS_OPTIONS_INIT;
    bc.token = "s3cret";
    co.credentials = protobuf_c_grpc2_call_credentials_new_bearer(&bc);

(For a token that changes, write credentials of your own, as above.)

On a server, give a `verify` function that checks the token and answers with a
verdict:

    static void verify(void *user_data, const char *token,
                       const ProtobufCGrpc2CallInfo *info,
                       ProtobufCGrpc2AuthDone done, void *done_data)
    {
        if (token_is_valid(token))
            done(done_data, PROTOBUF_C_GRPC2_OK, NULL, "alice");   /* the principal */
        else
            done(done_data, PROTOBUF_C_GRPC2_UNAUTHENTICATED, "bad token", NULL);
    }
    ProtobufCGrpc2BearerAuthOptions ba = PROTOBUF_C_GRPC2_BEARER_AUTH_OPTIONS_INIT;
    ba.verify = verify;
    so.auth = protobuf_c_grpc2_server_auth_new_bearer(&ba);

A call without a bearer token is answered `UNAUTHENTICATED` without asking
`verify`. `verify` may answer at once, as here, or later (checking the token
with another service, say).

### Basic Auth

On a client, `protobuf_c_grpc2_call_credentials_new_basic()` takes a
`ProtobufCGrpc2BasicCredentialsOptions` (`username`, which must not contain a
colon, and `password`) and sends `authorization: Basic
<base64(user:password)>` (RFC 7617). Since that is the password itself, the
TLS rule above applies to it with full force.

On a server, `protobuf_c_grpc2_server_auth_new_basic()` takes a list of users
and a *password checker*. The checker is a plugin object, so any hash will do:
a `check` function, an optional `name`, and an optional `destroy` (called when
the authenticator is destroyed; a checker without state is one static object
and needs none). It is asynchronous because good password hashes are slow on
purpose: run them on a thread pool and answer with `done` from the loop
thread, or answer before returning if the hash is cheap:

    static void check(ProtobufCGrpc2PasswordChecker *self, const char *password,
                      const char *hashed_password,
                      ProtobufCGrpc2CheckPasswordDone done, void *done_data)
    {
        done(done_data, my_hash_verify(password, hashed_password));
    }
    static ProtobufCGrpc2PasswordChecker my_checker = { "bcrypt", check, NULL };

    ProtobufCGrpc2BasicAuthUser users[] = {
        { "alice", alice_hash, NULL, NULL, NULL },         /* may call anything */
        { "bob",   bob_hash,   only_reads, &bob_policy, free_policy },
    };
    ProtobufCGrpc2BasicAuthOptions ba = PROTOBUF_C_GRPC2_BASIC_AUTH_OPTIONS_INIT;
    ba.users = users;  ba.n_users = 2;
    ba.password_checker = &my_checker;
    so.auth = protobuf_c_grpc2_server_auth_new_basic(&ba);

Once the password is right, the user's *authorizer* (optional) decides whether
this call is allowed: `void authorizer(const ProtobufCGrpc2CallInfo *info, void
*authorizer_data, ProtobufCGrpc2AuthDone done, void *done_data)`, which also
may answer now or later and says `PERMISSION_DENIED` to refuse. The handler's
principal is the user name (or what the authorizer answers with instead).
Unknown users and wrong passwords get the same `UNAUTHENTICATED` answer; to
also hide *when* a user is unknown, set `unknown_user_hashed_password` so that
a decoy check takes the same time. `protobuf_c_grpc2_password_checker_plain()`
compares plain text, for tests only.

Ready-made checkers for real hashes are in `protobuf-c-grpc2-password.h`
(library `protobuf-c-grpc2-password`, built when `crypt_r(3)` or libsodium is
found; `--without-password` / `-DWITH_PASSWORD=OFF` skip it).
`protobuf_c_grpc2_password_checker_new_crypt()` verifies what the system's
`crypt_r` knows: bcrypt (`$2b$`), sha512-crypt, yescrypt... (bcrypt is not
there on macOS), and `_new_sodium()` verifies libsodium's argon2id/argon2i
(`crypto_pwhash_str()`) and scrypt hashes, everywhere. Both run the check on a
small pool of worker threads and answer on the loop thread through the I/O
system's `post`, so they need one with `post`:

    ProtobufCGrpc2ThreadedCheckerOptions co =
        PROTOBUF_C_GRPC2_THREADED_CHECKER_OPTIONS_INIT;
    co.io = io;  co.n_threads = 4;          /* default 2 */
    ba.password_checker = protobuf_c_grpc2_password_checker_new_sodium(&co);

A hash a checker does not recognise never matches. Each constructor returns
NULL if its library was not available when this one was built. The password
arrives in the clear: use
basic authentication only on TLS connections.

### OAuth 2.0 (clients)

`protobuf_c_grpc2_call_credentials_new_oauth()` (`protobuf-c-grpc2-oauth.h`,
library `protobuf-c-grpc2-oauth`) makes call credentials that get an access
token from an authorization server's token endpoint (RFC 6749), cache it, renew
it shortly before it expires and send `authorization: Bearer <token>` with every
call. There is no server side: what a server accepts (introspection, JWT
signature checks, a session store) depends on the backend, so a server keeps
using `protobuf_c_grpc2_server_auth_new_bearer()` with a verifier that knows it.

The grants differ in what they send and what a failure means, so each is
handled on its own terms: `CLIENT_CREDENTIALS` (service to service: there is
no refresh token, the grant is just asked again) and `REFRESH_TOKEN` (the
program holds a refresh token from a login done elsewhere; a rotated one is
kept and handed to `on_refresh_token` so you can store it, and a refresh token
the server calls `invalid_grant` is dead for good, so it is not sent again).
The client proves itself with HTTP Basic (default), in the body, or as a public
client (`client_auth`); `scope` and `extra_params` (`audience`, `resource`...)
are sent as given.

    ProtobufCGrpc2CurlTransportOptions to =
        PROTOBUF_C_GRPC2_CURL_TRANSPORT_OPTIONS_INIT;
    to.io = io;                            /* needs `post`, like the checkers */
    ProtobufCGrpc2OAuthOptions oa = PROTOBUF_C_GRPC2_OAUTH_OPTIONS_INIT;
    oa.grant = PROTOBUF_C_GRPC2_OAUTH_CLIENT_CREDENTIALS;
    oa.transport = protobuf_c_grpc2_token_transport_new_curl(&to);
    oa.token_url = "https://auth.example/oauth/token";
    oa.client_id = "svc";  oa.client_secret = secret;  oa.scope = "read write";
    co.credentials = protobuf_c_grpc2_call_credentials_new_oauth(&oa);

How the HTTP POST is made is a plugin too (`ProtobufCGrpc2TokenTransport`);
the curl one runs each request on a worker thread and answers on the loop. Calls
that need a token while one is being fetched share that one request, a renewal
that fails while the old token is still good keeps using it, and after a failed
fetch the next attempt waits `retry_backoff_ms`. Network trouble, 429 and 5xx
are `UNAVAILABLE`; a refusal (`invalid_client`, `invalid_grant`...) is
`UNAUTHENTICATED`, `invalid_scope` `PERMISSION_DENIED`. The token endpoint must
be `https://`, and redirects are not followed.

The token endpoint's answer is read with protobuf-c's JSON reader
(`protobuf-c/protobuf-c-json.h`, in a secure mode that wipes what it used, so
the tokens do not linger in freed memory), into the message of
`oauth/token-response.proto`; its generated code is checked in. The library is
built only if the protobuf-c it finds has that header, and is skipped with a
message otherwise. The password grant, the
interactive (device and authorization code) grants and JWT client
authentication are not implemented.

## Building a client

A client is a "channel" to one server: it connects lazily on the first call
(queueing calls until the connection is up), reconnects after a lost
connection, and backs off after failed attempts.

    ProtobufCGrpc2ClientOptions o = PROTOBUF_C_GRPC2_CLIENT_OPTIONS_INIT;
    o.host = "example.com";
    o.port = 50051;
    o.io = protobuf_c_grpc2_io_system_new_uv(&uv);     /* options as for the server */
    o.secure_transport =                                          /* optional TLS */
        protobuf_c_grpc2_secure_transport_system_new_openssl(&ssl);
    ProtobufCGrpc2Client *client = protobuf_c_grpc2_client_new(&o);
    ProtobufCService *svc = protobuf_c_grpc2_client_get_service(client, &desc);
    /* call through svc with the generated callers */
    protobuf_c_grpc2_client_free(client);

For TLS, configure the `SSL_CTX` with the trust roots and
`SSL_VERIFY_PEER` (with GnuTLS, put the trust roots in the credentials); the server name checked (and sent as SNI) is `host` unless
`server_name` says otherwise. The service handle stays valid across
reconnects.

Connection rules: a lost connection fails the calls in flight with
`UNAVAILABLE`, and the next call reconnects at once. A connection attempt
that fails (or a connection that never gets an answer from the server, such
as a failed TLS handshake) starts a backoff, 1 s growing x1.6 up to 120 s
(`initial_backoff_ms`, `max_backoff_ms`): calls made during it fail
immediately with `UNAVAILABLE` rather than waiting. A connection attempt
gives up after 20 s (`connect_timeout_ms`). There is one connection per
client and no name-resolution or load-balancing policy beyond trying the
host's addresses in order.

## Timeouts

A client sets a timeout per service handle (handles are cheap, so use one
per timeout):

    ProtobufCService *svc = protobuf_c_grpc2_conn_client_service(conn, &desc);
    protobuf_c_grpc2_client_service_set_timeout_ms(svc, 2000);

Calls made through it get a deadline, sent as `grpc-timeout`. A call past its
deadline is cancelled and completes with `PROTOBUF_C_GRPC2_DEADLINE_EXCEEDED`
(see `on_call_done`). A server enforces the client's `grpc-timeout` too
(`ProtobufCGrpc2ServerOptions` has `default_timeout_ms` for calls without one
and `max_timeout_ms` as a cap); a malformed `grpc-timeout` is ignored. The
handler is not yet told that its call timed out: it can keep running and its
later responses are dropped.

Deadlines are driven by the same timer as the HTTP/2 protocol timers
(`protobuf_c_grpc2_conn_get_timeout_ns()` / `..._handle_expiry()`); the
built-in pump does this for you.

## Statistics

Servers and clients count their calls and connections, and hand out a
snapshot on request:

    ProtobufCGrpc2Stats *st = protobuf_c_grpc2_server_get_stats(server);
    printf("%llu calls pending, %llu completed (%llu failed)\n",
           (unsigned long long) st->pending, (unsigned long long) st->completed,
           (unsigned long long) st->failed);
    for (size_t i = 0; i < st->n_methods; i++) {
        const ProtobufCGrpc2MethodStats *m = &st->methods[i];
        printf("  %s.%s: %llu in, %llu out\n", m->service->name, m->method->name,
               (unsigned long long) m->inbound, (unsigned long long) m->outbound);
    }
    protobuf_c_grpc2_server_free_stats(server, st);

(`protobuf_c_grpc2_client_get_stats()` and `_free_stats()` are the same for a
client.) `pending` calls have begun and are not over, `completed` calls are
over, and `failed` is the part of those that ended with a status other than
OK. `inbound` and `outbound` count messages, from the point of view of whoever
is asked: a server's inbound messages are requests and its outbound ones
responses, a client's the other way round. For a unary method on a server,
`inbound` is therefore about `completed + pending` and `outbound` about
`completed - failed`; streaming methods count every message. The snapshot also
has the numbers of connections made and ended and, for a client, connection
attempts that failed.

`protobuf_c_grpc2_stats_to_string(st)` formats a snapshot for a log (a line of
totals, then a line per method, with the durations if `has_timings` is set) as
a string to `free()`.

A server counts a call from the moment it knows the method (so calls an
authenticator turns down count as failed) and ignores requests for methods it
does not have; a client counts a call when it is invoked, including one that
fails at once. Snapshots list the methods that have had a call, and leave out the
others (which would be all zeros); a client adds up all the handles of a
service and all its connections.

The counting is done by a plugin, defined in `protobuf-c-grpc2-stats.h`, a
*stats updater* that the server or client makes with the `stats_factory` of its
options and then tells what happens: `method_start` (which returns a cookie
for the other calls), `method_input`, `method_output`, `method_end`,
`service_added`, `get_stats` and, for the two kinds of updater, which are
different structs so that neither carries what only the other needs, the
connection events (`connection_opened`, `connection_closed`, and for a client
`connect_failed`). They only increment counters. Without a `stats_factory`
you get `protobuf_c_grpc2_stats_factory_default()`, which keeps totals and a
breakdown per method; `protobuf_c_grpc2_stats_factory_small()` keeps the
totals only (`n_methods` is then 0), a few numbers instead of a table. Write a
factory of your own to feed a metrics system as things happen.

Timing is optional too. An updater that sets `method_finished_duration` gets
each call's duration in nanoseconds, after `method_end`; the library reads the
clock only for updaters that do. Of the stock factories,
`protobuf_c_grpc2_stats_factory_default_timed()` and
`protobuf_c_grpc2_stats_factory_small_timed()` do (the others do not, and cost
no clock reads): their snapshots have `has_timings` set, and the total and
longest duration of all calls and of every method (`total_duration_ns` with
`completed` gives the mean). A logger should print the durations only when
`has_timings` is true, as they are 0 otherwise.

Updaters run on the loop thread, like everything else in the library, and have
no locking: ask for snapshots on that thread too (post to it from another
thread, with the I/O system's `post`). Clients and servers made only with the
sans-I/O API's connections (`protobuf_c_grpc2_conn_client_new()`) have no
statistics to ask for.

## Without the built-in pump (sans-I/O)

You can also own the sockets yourself:

* Server: `protobuf_c_grpc2_server_new(NULL)` and `..._add_service()`, then
  `protobuf_c_grpc2_conn_server_new()` per accepted connection.
* Client: `protobuf_c_grpc2_conn_client_new()` (options:
  `ProtobufCGrpc2ConnOptions`, initialised with
  `PROTOBUF_C_GRPC2_CONN_OPTIONS_INIT`), then
  `protobuf_c_grpc2_conn_client_service()` for a `ProtobufCService` of a
  generated service descriptor, and call the generated caller functions.
* Move bytes with `protobuf_c_grpc2_conn_read()` and
  `protobuf_c_grpc2_conn_write()`.

Streaming methods use `ProtobufCService::invoke` as documented in
`protobuf-c.h`: `PROTOBUF_C_OUTPUT_STREAMING` calls deliver many responses and
a final NULL; `PROTOBUF_C_INPUT_STREAMING` calls return a
typed stream, `<Request>__InputStream`, on which the caller sends requests with
the generated `<request>__input_stream__send()`, and ends the stream, which
also releases it, by sending NULL (or with `protobuf_c_input_stream_send()` on
its `base` member, which checks the message type at run time).
Stream implementations set `input_descriptor` to the request type. Errors are reported through the
`on_call_done` option.

## Stress testing

`stress/driver.cc` forks a server and N clients on one machine. Each client
keeps a fixed number of requests in flight and stops after a given number of
them have been answered; the program prints throughput and latency and exits
nonzero if any call failed or went missing. It is built once per I/O backend
(`stress-uv`, `stress-poll`, `stress-dispatch`, `stress-dispatch-embed`, `stress-glib`) by CMake and by `make check`, which also runs a
short run of every method (`stress/smoke.sh`).

    stress-poll -n 8 -p 50 -r 5000 -m mixed -d 1

* `-n` clients (default 1), `-p` requests in flight per client (10),
  `-r` responses each client waits for (1000), `-P` port (50099).
* `-m` picks the method: `noop` (answers at once), `spin` (the server
  busy-waits `-d` milliseconds), `delay` (the server answers after `-d`
  milliseconds from a timer), `echo` (a bidirectional stream of `-c`
  messages, each answered), `lookup` (a small address book: the request is a
  first and last name, the response is a stream of that person's address
  records; see below), or `mixed` (all of them in turn).
* `-S` and `-C` pick the implementation of the server and of the clients:
  `c` (this library, the default) or `cpp` (gRPC C++). They are separate, so
  `-S cpp -C c` runs this library's clients against a gRPC C++ server (and
  `-S c -C cpp` the reverse), which checks the two against each other. The C++
  side (`stress/impl-cpp.cc`, written with the callback API) is built if
  pkg-config finds `grpc++` (perhaps with `PKG_CONFIG_PATH`; its `protoc` and
  `grpc_cpp_plugin` must be those of the same installation as libgrpc++), and
  can be turned off with `-DWITH_GRPCPP=OFF` / `--without-grpcpp`; `smoke.sh`
  then runs every method for each combination. If libgrpc++ is in a directory
  that is not on the linker's path, give Autotools
  `LDFLAGS=-Wl,-rpath,<dir>`.
* `-S` and `-C` also take a program in any language, as a path (or
  `exec:` and a path), for instance `-S exec:stress/rust/target/release/stress-rust`.
  The driver starts it with `server` or `client` and the options (`--port`,
  `--method`, `--pending`, `--requests`, `--duration-ms`, `--echo-count`,
  `--book`) and talks to it in lines on its standard input and output (the
  protocol is described in `stress/common.h`): a server says `ready` once it
  listens; a client connects (with one call that is not counted), says
  `ready`, and waits for `go`; the driver sends `go` to all of the clients
  at once when every one is ready, so the time reported leaves out all of
  the setup, and a client ends with one `result ...` line. The implementations
  written in C and C++ use the same protocol. `stress/rust` is a tonic
  implementation: CMake builds it with cargo (`-DWITH_RUST=OFF` to skip) and
  `smoke.sh` runs it against the others; with Autotools, run `cargo build
  --release` in `stress/rust` (with `PROTOC` set) and `smoke.sh` will find the
  binary, or set `STRESS_RUST`. `stress/go` is a grpc-go implementation, built
  the same way (`-DWITH_GO=OFF` to skip; otherwise run `stress/go/build.sh`,
  which needs `go` and `protoc`; `STRESS_GO` names the binary). An
  interpreter works the same way if the script has a `#!` line.
* `-g` the C server's flood protection (`glitch_ratelim_burst` and
  `glitch_ratelim_rate` of the server options). The default bucket is too small
  for a gRPC C++ client at full speed: it sends a WINDOW_UPDATE for every
  response, which arrives after the stream has closed, and the HTTP/2 library
  counts each of those against the bucket and closes the connection when it is
  empty. A run of `-S c -C cpp` at tens of thousands of calls per second needs
  something like `-g 100000000`.
* `-f` the address book for `lookup` and `mixed`: `stress/addresses.tsv` is
  100 invented records, tab separated (first name, last name, street, city,
  state, zip, phone). The server answers from it, and each client checks every
  record it receives against the file and the number of records per call. Some
  queries give a person with two addresses, some only a last name (so several
  people), and every seventh asks for somebody who is not in the book (an empty
  stream).

The program is split so that the implementations are parallel:
`common.h`/`common.c` (the options, the address book, the checks, the latency
log), `impl-c.c` (this library's server and client, on the event loop backend
the binary is linked with), `impl-cpp.cc` (gRPC C++) and `driver.cc` (options,
forking, the report).

## Examples

`examples/` has a trivial libuv server and client for a small Greeter service
(`greeter.proto`: one unary, one server-streaming and one client-streaming
method), both written with the options structs:

    ./examples/libuv-server 50051 &
    ./examples/libuv-client 127.0.0.1 50051 world

Pass a certificate and key to the server (`libuv-server PORT cert.pem
key.pem`) to serve TLS, and a CA file to the client (`libuv-client HOST PORT
NAME ca.pem`) to verify it. They are built when libuv is found
(`--disable-examples` / `-DBUILD_EXAMPLES=OFF` to skip), and `make check` /
`ctest` runs them against each other, over TLS too when the `openssl` tool
is available.

`examples/background-rpc.c` runs a server and a client in a background thread
of their own and calls the client from several threads (see "Running RPC in a
thread you can ignore"); it needs only the poll adapter, and runs as a test.

Limitations: no message compression, no general metadata API (only the
authentication headers above), and no cancellation
or deadline notification for handlers. The client has no retries, load
balancing or name-resolution policies, and uses a single connection. Apart
from thread safe clients and servers, nothing is thread safe.

[ng2]: https://github.com/nghttp2/nghttp2

## License

BSD 2-clause, the same as protobuf-c; see `LICENSE`.
