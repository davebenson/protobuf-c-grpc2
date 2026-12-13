# etcd-client

A command line client of [etcd](https://etcd.io), whose only client API is
gRPC, written on the poll adapter. It is the library's test against a real,
widely used gRPC server rather than one of its own.

`etcd.proto` is the part of etcd's v3 API it uses (the KV, Watch and Lease
services, with the field numbers of etcd's own `rpc.proto`, so that it speaks to
a real etcd; the rest of what etcd sends is skipped as unknown fields).

    etcd-client [-h HOST] [-p PORT] COMMAND

| command | what it does | gRPC call |
| --- | --- | --- |
| `put KEY VALUE [LEASE_ID]` | store a value | KV.Put (unary) |
| `get KEY [--prefix]` | print `KEY=VALUE` | KV.Range (unary) |
| `del KEY [--prefix]` | delete | KV.DeleteRange (unary) |
| `lease-grant TTL` | a lease that expires unless kept alive | Lease.LeaseGrant (unary) |
| `keepalive LEASE_ID [N]` | keep it alive, N answers | Lease.LeaseKeepAlive (bidirectional stream) |
| `watch KEY [--prefix] [N]` | print `PUT k=v` / `DELETE k` as they happen, N events | Watch.Watch (bidirectional stream) |

## The test

`smoke-test.sh` starts etcd in a container (docker; `ETCD_IMAGE` overrides
`quay.io/coreos/etcd:v3.5.17`), on a port docker chooses, and checks every
command against it, including a watch that sees writes made while it runs. It
exits 77, which `make check` and `ctest` count as skipped, if there is no docker
or the image cannot be pulled, so a machine without them still passes.

    examples/etcd/smoke-test.sh build/examples/etcd/etcd-client

Notes from writing it: etcd does not end a watch stream when the client half-closes
it (it waits for the call to be dropped), unlike the lease stream, which it ends
at once; so `watch` finishes when its cancel request has been answered.
