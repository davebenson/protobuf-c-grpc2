# grpcurl-clone

A command line tool in the manner of [grpcurl](https://github.com/fullstorydev/grpcurl):
it calls gRPC services with JSON and asks servers what they serve. It was written
to find what protobuf-c-grpc2 lacks for such a tool, so the part that matters
most is [the gaps](#gaps) below.

    grpcurl-clone [flags] [address] list [service]
    grpcurl-clone [flags] [address] describe [symbol]
    grpcurl-clone [flags] address service/method

* **`list`, `describe`:** with an address, they ask the server's reflection
  service (`list` shows the services, or the methods of one; `describe` prints
  a service, method, message or enum as `.proto` text). Without one, they show
  the services compiled into the program: Greeter, etcd's KV, Watch, Lease and
  Auth, the file store, and the reflection service.
* **A call:** `-d` is the request as JSON (several values, or `@` for standard
  input, for a stream of requests); the responses are written as JSON. Unary,
  server streaming, client streaming and bidirectional methods all work.
* **`-api sync|async`:** which of the library's client APIs makes the calls and
  the reflection requests: `ProtobufCGrpc2SyncClient` (calls that wait, with
  `ProtobufCSyncSvc` and pull streams) or `ProtobufCGrpc2Client` on the poll
  loop (callbacks and push streams). The two give the same results; the
  [smoke test](smoke-test.sh) runs everything on both.
* **Exit status:** as grpcurl's, 64 plus the gRPC status of a failed call (so
  `UNAVAILABLE`, 14, is 78); 2 for bad usage, 1 for other failures.

## Flags

| grpcurl flag | here |
| --- | --- |
| `-plaintext`, `-insecure`, `-cacert`, `-cert`, `-key`, `-servername`, `-authority` | yes (needs OpenSSL for TLS) |
| `-d` (including `@`), `-H`, `-rpc-header`, `-reflect-header` | yes: headers are call credentials (see gap 2) |
| `-emit-defaults`, `-allow-unknown-fields`, `-msg-template` | yes (the template has the defaults, not sample values) |
| `-max-time`, `-connect-timeout`, `-keepalive-time`, `-max-msg-sz` | yes |
| `-v` | says what it resolved; the headers and trailers it should show are gap 2 |
| `-version`, `-help` | yes |
| `-use-reflection` | yes: the descriptors of a call come from the server's reflection (through the registry), for any service, compiled in or not |
| `-proto`, `-protoset`, `-import-path` | no: gap 1 (not wired) |
| `-unix` | yes (the address is a socket path) |
| `-format text` | yes (the protobuf text format, one message per request) |
| `-user-agent` | yes (`ProtobufCGrpc2ClientOptions::user_agent`) |
| `-use-compression`, `-expand-headers` | no: gap 4 (and `-expand-headers` is not done) |

## Gaps

What writing it showed that protobuf-c-grpc2 (or protobuf-c) does not have, most
important first:

1. **`.proto` files.** A call to a service that the program has not been built with
   works: it takes its descriptors from the server's reflection service, through
   the registry (`protobuf-c-registry.h`), which makes message and service
   descriptors at run time, with the streaming of the methods. What it cannot do
   is read `.proto` files or descriptor sets given as flags (`-proto`,
   `-protoset`, `-import-path`): the registry can parse them
   (`protobuf_c_registry_parse_proto_string()`, descriptor sets), the flags are
   not wired. A server without reflection can only be called for services that
   are compiled in.
2. **Response metadata and per-call request metadata.** A call's outcome is the
   messages and a status: there is no way to read the response headers or the
   trailers (grpcurl's `-v` prints them), and request headers are those of the
   client's call credentials, the same for every call (`-H` is one such
   object), not an argument of a call. Cleartext headers need
   `allow_insecure_credentials`.
3. **Status details.** An error carries a code and a message, and library-made
   details (`ProtobufCGrpc2TlsFailure`, `ProtobufCGrpc2IoFailure`), but not the
   `grpc-status-details-bin` that servers send (a `google.rpc.Status` with
   `Any` details), which grpcurl prints.
4. **Compression.** No `grpc-encoding`.
5. **Not gaps of the library, but simplifications:** the requests are all read
   before the first is sent (a stream could be fed from standard input as it
   arrives, with either API); only `grpc.reflection.v1` is asked for, not
   `v1alpha` (a server with only the old one fails); a message template has
   defaults rather than sample values.

## Building and testing

It is built with the examples (CMake and autotools), needs the poll adapter, and
uses OpenSSL for TLS if there is any. `smoke-test.sh` runs `libuv-server` (which
serves reflection) and calls it with both APIs, in cleartext and over TLS with a
throwaway certificate, and, if docker is there, runs the bidirectional calls
against etcd (`etcdserverpb.Watch/Watch`).
