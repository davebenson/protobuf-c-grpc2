# Benchmarks

protobuf-c-grpc2 against gRPC C++, tonic (Rust) and grpc-go, with the stress
test (`stress/`): one million calls of the address book lookup, a server
streaming call whose answer is on average 2.27 address records.

"C" is this library (the poll(2) backend); "Other" is gRPC C++, Rust or Go.
"Client C / Server Other" is the C client against the other server, and so on.

## Summary

Latency, in microseconds, from sending a call to the arrival of each of its
replies. Smaller is better.

**Median**

|                              | C++  | Rust | Go   |
|------------------------------|-----:|-----:|-----:|
| Client C / Server C          | 400  | 400  | 400  |
| Client C / Server Other      | 1346 | 688  | 812  |
| Client Other / Server C      | 1279 | 1214 | 846  |
| Client Other / Server Other  | 2134 | 870  | 1148 |

**Mean ± standard deviation**

|                              | C++         | Rust        | Go          |
|------------------------------|------------:|------------:|------------:|
| Client C / Server C          | 404 ± 34    | 404 ± 34    | 404 ± 34    |
| Client C / Server Other      | 1829 ± 1977 | 822 ± 1029  | 891 ± 438   |
| Client Other / Server C      | 1303 ± 607  | 1296 ± 865  | 887 ± 310   |
| Client Other / Server Other  | 2812 ± 2339 | 1401 ± 4151 | 1308 ± 761  |

(The C / C row is one run; it is the same in every column.)

## Throughput

Calls per second, the whole run (4 clients). Larger is better.

|                              | C++    | Rust    | Go      |
|------------------------------|-------:|--------:|--------:|
| Client C / Server C          | 315000 | 315000  | 315000  |
| Client C / Server Other      | 57100  | 146500  | 140900  |
| Client Other / Server C      | 89400  | 88800   | 140000  |
| Client Other / Server Other  | 36400  | 79400   | 96200   |

## Details

| Server | Client | Time | Calls/s | Mean ± stddev | Median | p99 | Max | Errors |
|--------|--------|-----:|--------:|--------------:|-------:|----:|----:|-------:|
| C      | C      | 3.17 s  | 314990 | 404 ± 34     | 400  | 515   | 1292   | 0 |
| C      | C++    | 11.18 s | 89423  | 1303 ± 607   | 1279 | 2542  | 45371  | 0 |
| C++    | C      | 17.51 s | 57099  | 1829 ± 1977  | 1346 | 7938  | 90042  | 0 |
| C++    | C++    | 27.50 s | 36366  | 2812 ± 2339  | 2134 | 10272 | 135798 | 0 |
| C      | Rust   | 11.26 s | 88811  | 1296 ± 865   | 1214 | 3467  | 64706  | 0 |
| Rust   | C      | 6.82 s  | 146548 | 822 ± 1029   | 688  | 3460  | 56362  | 0 |
| Rust   | Rust   | 12.59 s | 79432  | 1401 ± 4151  | 870  | 12327 | 250745 | 0 |
| C      | Go     | 7.14 s  | 139970 | 887 ± 310    | 846  | 1888  | 5579   | 0 |
| Go     | C      | 7.10 s  | 140893 | 891 ± 438    | 812  | 2039  | 11123  | 0 |
| Go     | Go     | 10.40 s | 96190  | 1308 ± 761   | 1148 | 3884  | 10822  | 0 |

Latencies are in microseconds. Every run answered all 1,000,000 calls with
2,274,256 replies and no errors.

## Memory

Peak resident set size (MB) of each process, as the driver's `wait4()` reports
it: the server, and one of the 4 clients (the mean of the four; the largest was
never more than 1.5 MB above it). Smaller is better. The server is one
process and each client is one process, so the whole run is the server plus
four clients.

| Server | Client | Server MB | Client MB (each) |
|--------|--------|----------:|-----------------:|
| C      | C      | 2.9       | 4.3              |
| C      | C++    | 3.4       | 15.9             |
| C++    | C      | 18.8      | 4.4              |
| C++    | C++    | 24.3      | 13.7             |
| C      | Rust   | 3.4       | 26.6             |
| Rust   | C      | 8.9       | 4.3              |
| Rust   | Rust   | 10.5      | 26.7             |
| C      | Go     | 3.5       | 29.3             |
| Go     | C      | 22.9      | 4.4              |
| Go     | Go     | 26.3      | 28.9             |

These come from a second pass over the ten combinations, made after the
driver learned to report memory; its throughput and latency differ a little
from the tables above (by up to about 10 percent, and Rust and Go by more
in a few cells), which is the run-to-run variation, not a change in the code.
The memory figures are the peak of the whole process, including the runtime
(the Go and Rust runtimes, the gRPC C++ thread pool) and the code and
libraries that are mapped in, not only what the calls use, and they were not
repeated.

The two rows with the Rust server were measured again, later, after a fix to
the stress test: its Rust server had not set `TCP_NODELAY`. Each of the two is
the median of three runs by throughput, throughput, latency and memory alike,
on a machine that was doing other things.

## How it was measured

* Machine: Apple M1 Pro, 8 cores, macOS 14.4. Everything ran on it, over the
  loopback interface: the server, and 4 client processes.
* `stress-poll -n 4 -p 32 -r 250000 -m lookup -g 100000000 -S <server> -C <client>`:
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
* The standard deviation is within one run. Each combination was run once
  here; in the configurations that I repeated, the throughput changed by up to
  about 10 percent from run to run, so smaller differences mean nothing.
* The C server was started with `-g 100000000`, a very large flood protection
  bucket: gRPC C++ clients (and others) make the default one run dry at this
  speed, see `glitch_ratelim_burst` in the server options.
* Versions: gRPC C++ 1.62.2 (callback API), tonic 0.14.9 on tokio 1.x (rustc
  1.98), grpc-go 1.85.0 (Go 1.27.1), protobuf-c-grpc2 and nghttp2-v2 as in this
  tree. Release builds.

## What to read from it

* The C client and server together are the fastest, by a factor of two or
  more in throughput, for this call. These runs do not say why; the other
  implementations spend more time per message, and I have not profiled any of
  them.
* None of the other implementations was tuned (thread counts, window sizes,
  batching, connection count), so their numbers are what a straightforward
  implementation of the service gives, not the best they can do. The C server
  is a single thread and does not use the other cores.
* The C server needs 3 MB; the others 8 to 26 MB. The C client needs 4 MB; the
  others 14 to 29 MB. Part of that is the runtime and the libraries rather
  than per call state, and I have not separated them.
* All of the implementations answered every call correctly (the clients check
  each reply and the reply count).

## Reproducing

    # build (CMake builds the C++, Rust and Go implementations if it finds
    # grpc++, cargo and go)
    cmake -DCMAKE_BUILD_TYPE=Release <source dir> && make

    ./stress-poll -n 4 -p 32 -r 250000 -m lookup -f stress/addresses.tsv \
        -g 100000000 -S c -C exec:stress-rust/release/stress-rust

`-S` and `-C` take `c`, `cpp`, or a program (see [stress/README.md](stress/README.md)).
