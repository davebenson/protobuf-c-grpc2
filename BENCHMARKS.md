# Benchmarks

protobuf-c-grpc2 against gRPC C++, tonic (Rust) and grpc-go, with the stress
test (`stress/`): one million calls of the address book lookup, a server
streaming call whose answer is on average 2.27 address records.

"C" is this library (the epoll backend); "Other" is gRPC C++, Rust or Go.
"Client C / Server Other" is the C client against the other server, and so on.
Each combination was run three times, and every number for it is from the run
with the median throughput.

## Summary

Latency, in microseconds, from sending a call to the arrival of each of its
replies. Smaller is better.

**Median**

|                              | C++  | Rust | Go   |
|------------------------------|-----:|-----:|-----:|
| Client C / Server C          | 924  | 924  | 924  |
| Client C / Server Other      | 1549 | 1822 | 1931 |
| Client Other / Server C      | 3252 | 1992 | 2652 |
| Client Other / Server Other  | 5118 | 3079 | 4017 |

**Mean ± standard deviation**

|                              | C++         | Rust        | Go          |
|------------------------------|------------:|------------:|------------:|
| Client C / Server C          | 928 ± 119   | 928 ± 119   | 928 ± 119   |
| Client C / Server Other      | 2704 ± 3218 | 1912 ± 768  | 2191 ± 1164 |
| Client Other / Server C      | 3468 ± 1523 | 2108 ± 915  | 2887 ± 1341 |
| Client Other / Server Other  | 5651 ± 2757 | 3251 ± 1423 | 4437 ± 2297 |

(The C / C row is the same in every column.)

## Throughput

Calls per second, the whole run (4 clients). Larger is better.

|                              | C++    | Rust    | Go      |
|------------------------------|-------:|--------:|--------:|
| Client C / Server C          | 136200 | 136200  | 136200  |
| Client C / Server Other      | 40900  | 63600   | 57900   |
| Client Other / Server C      | 33100  | 48700   | 43500   |
| Client Other / Server Other  | 19400  | 32900   | 28500   |

## Details

| Server | Client | Time | Calls/s | Mean ± stddev | Median | p99 | Max | Errors |
|--------|--------|-----:|--------:|--------------:|-------:|----:|----:|-------:|
| C      | C      | 7.34 s  | 136200 | 928 ± 119    | 924  | 1043  | 10724 | 0 |
| C      | C++    | 30.22 s | 33095  | 3468 ± 1523  | 3252 | 8258  | 21172 | 0 |
| C++    | C      | 24.47 s | 40867  | 2704 ± 3218  | 1549 | 15820 | 49712 | 0 |
| C++    | C++    | 51.57 s | 19392  | 5651 ± 2757  | 5118 | 14222 | 26645 | 0 |
| C      | Rust   | 20.54 s | 48675  | 2108 ± 915   | 1992 | 4843  | 13682 | 0 |
| Rust   | C      | 15.73 s | 63590  | 1912 ± 768   | 1822 | 4191  | 10258 | 0 |
| Rust   | Rust   | 30.37 s | 32932  | 3251 ± 1423  | 3079 | 7509  | 16626 | 0 |
| C      | Go     | 22.98 s | 43524  | 2887 ± 1341  | 2652 | 7835  | 22665 | 0 |
| Go     | C      | 17.26 s | 57938  | 2191 ± 1164  | 1931 | 5901  | 15847 | 0 |
| Go     | Go     | 35.13 s | 28468  | 4437 ± 2297  | 4017 | 11962 | 39735 | 0 |

Latencies are in microseconds. Every run answered all 1,000,000 calls with
2,274,256 replies and no errors.

## Memory

Peak resident set size (MB) of each process, as the driver's `wait4()` reports
it: the server, and one of the 4 clients (the mean of the four). Smaller is
better. The server is one process and each client is one process, so the
whole run is the server plus four clients.

| Server | Client | Server MB | Client MB (each) |
|--------|--------|----------:|-----------------:|
| C      | C      | 4.1       | 8.4              |
| C      | C++    | 4.2       | 26.3             |
| C++    | C      | 33.2      | 8.4              |
| C++    | C++    | 50.2      | 23.8             |
| C      | Rust   | 4.0       | 20.2             |
| Rust   | C      | 6.9       | 8.2              |
| Rust   | Rust   | 7.3       | 20.2             |
| C      | Go     | 4.1       | 28.2             |
| Go     | C      | 22.9      | 8.4              |
| Go     | Go     | 23.2      | 29.1             |

This is the peak of the whole process, including the runtime (the Go and Rust
runtimes, the gRPC C++ thread pool) and the code and libraries that are mapped
in, not only what the calls use. The C++ server's peak varied from run to run
(31 to 45 MB with the C client). [COMPARISONS.md](COMPARISONS.md) measures
memory more closely.

## How it was measured

* Machine: Intel Core i3-10110U (2 physical cores, 4 hardware threads), 16 GB,
  Linux 6.12.94, `powersave` governor, in a Debian 13 Docker container.
  Everything ran on it, over the loopback interface: the server, and 4 client
  processes, none of them pinned to a CPU, so they compete for the cores.
* `stress-epoll -n 4 -p 32 -r 250000 -m lookup -g 100000000 -S <server> -C <client>`:
  4 clients, each keeping 32 calls in flight until it has had 250,000 answered.
  The data is `stress/addresses.tsv` (100 records); a lookup finds a person
  (both names), or everybody with a last name, or nobody (every 7th call).
  Every reply is checked against the book, and so is the number of replies.
* The time is from the moment the driver tells all of the clients to start,
  which it does when every one of them is connected, to the last result, so
  process start and the first connection are not in it.
* Each client records the latency of every reply and reports the mean and
  standard deviation (two passes over the samples: the deviations from the
  mean, which does not lose digits or overflow as sum of squares does), the
  median and the 99th percentile. The driver combines the clients' means and
  standard deviations as one set of samples, so the mean and standard
  deviation above are those of all 2.27 million latencies of the run. The
  median, p99 and max are the average of the clients' medians, and the worst
  p99 and maximum of any client.
* The standard deviation is within one run. Throughput of the three runs of a
  combination agreed within 1 percent, except for the C++ server with the C
  client (6 percent, and its median latency ranged from 1424 to 2413).
* The C server was started with `-g 100000000`, a very large flood protection
  bucket: gRPC C++ clients (and others) make the default one run dry at this
  speed, see `glitch_ratelim_burst` in the server options.
* Versions: gRPC C++ 1.51.1 (callback API), tonic 0.14.9 on tokio 1.x (rustc
  1.98), grpc-go 1.85.0 (Go 1.27.1), protobuf-c-grpc2 and nghttp2-v2 as in this
  tree. Release builds.

## What to read from it

* The C client and server together have more than twice the throughput of any
  other pair here, for this call. These runs do not say why; I have not
  profiled any of them. CPU time per call is in
  [COMPARISONS.md](COMPARISONS.md).
* None of the other implementations was tuned (thread counts, window sizes,
  batching, connection count), so their numbers are what a straightforward
  implementation of the service gives, not the best they can do. The C server
  is a single thread and does not use the other cores.
* The C server needs 4 MB; the others 7 to 50 MB. The C client needs 8 MB; the
  others 20 to 29 MB. Part of that is the runtime and the libraries rather
  than per call state, and I have not separated them.
* All of the implementations answered every call correctly (the clients check
  each reply and the reply count).

## Reproducing

`stress/bench.sh` does these runs in the Docker image of the comparisons:

    stress/compare/run-docker.sh --check    # builds the image
    docker run --rm --network host --ulimit nofile=8192:8192 grpc2-compare stress/bench.sh

With `--host NAME`, `run-docker.sh` builds the image on another machine over
ssh; run the second command there. The driver is described in
[stress/README.md](stress/README.md).
