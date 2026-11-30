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
| Client C / Server Other      | 1346 | 696  | 812  |
| Client Other / Server C      | 1279 | 1214 | 846  |
| Client Other / Server Other  | 2134 | 1015 | 1148 |

**Mean ± standard deviation**

|                              | C++         | Rust        | Go          |
|------------------------------|------------:|------------:|------------:|
| Client C / Server C          | 404 ± 34    | 404 ± 34    | 404 ± 34    |
| Client C / Server Other      | 1829 ± 1977 | 828 ± 1263  | 891 ± 438   |
| Client Other / Server C      | 1303 ± 607  | 1296 ± 865  | 887 ± 310   |
| Client Other / Server Other  | 2812 ± 2339 | 1520 ± 3092 | 1308 ± 761  |

(The C / C row is one run; it is the same in every column.)

## Throughput

Calls per second, the whole run (4 clients). Larger is better.

|                              | C++    | Rust    | Go      |
|------------------------------|-------:|--------:|--------:|
| Client C / Server C          | 315000 | 315000  | 315000  |
| Client C / Server Other      | 57100  | 144000  | 140900  |
| Client Other / Server C      | 89400  | 88800   | 140000  |
| Client Other / Server Other  | 36400  | 75200   | 96200   |

## Details

| Server | Client | Time | Calls/s | Mean ± stddev | Median | p99 | Max | Errors |
|--------|--------|-----:|--------:|--------------:|-------:|----:|----:|-------:|
| C      | C      | 3.17 s  | 314990 | 404 ± 34     | 400  | 515   | 1292   | 0 |
| C      | C++    | 11.18 s | 89423  | 1303 ± 607   | 1279 | 2542  | 45371  | 0 |
| C++    | C      | 17.51 s | 57099  | 1829 ± 1977  | 1346 | 7938  | 90042  | 0 |
| C++    | C++    | 27.50 s | 36366  | 2812 ± 2339  | 2134 | 10272 | 135798 | 0 |
| C      | Rust   | 11.26 s | 88811  | 1296 ± 865   | 1214 | 3467  | 64706  | 0 |
| Rust   | C      | 6.94 s  | 144036 | 828 ± 1263   | 696  | 3707  | 68099  | 0 |
| Rust   | Rust   | 13.30 s | 75188  | 1520 ± 3092  | 1015 | 12414 | 172043 | 0 |
| C      | Go     | 7.14 s  | 139970 | 887 ± 310    | 846  | 1888  | 5579   | 0 |
| Go     | C      | 7.10 s  | 140893 | 891 ± 438    | 812  | 2039  | 11123  | 0 |
| Go     | Go     | 10.40 s | 96190  | 1308 ± 761   | 1148 | 3884  | 10822  | 0 |

Latencies are in microseconds. Every run answered all 1,000,000 calls with
2,274,256 replies and no errors.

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
* All of the implementations answered every call correctly (the clients check
  each reply and the reply count).

## Reproducing

    # build (CMake builds the C++, Rust and Go implementations if it finds
    # grpc++, cargo and go)
    cmake -DCMAKE_BUILD_TYPE=Release <source dir> && make

    ./stress-poll -n 4 -p 32 -r 250000 -m lookup -f stress/addresses.tsv \
        -g 100000000 -S c -C exec:stress-rust/release/stress-rust

`-S` and `-C` take `c`, `cpp`, or a program (see the README).
