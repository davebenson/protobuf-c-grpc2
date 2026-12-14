/*
 @licstart  The following is the entire license notice for the JavaScript code in this file.

 The MIT License (MIT)

 Copyright (C) 1997-2020 by Dimitri van Heesch

 Permission is hereby granted, free of charge, to any person obtaining a copy of this software
 and associated documentation files (the "Software"), to deal in the Software without restriction,
 including without limitation the rights to use, copy, modify, merge, publish, distribute,
 sublicense, and/or sell copies of the Software, and to permit persons to whom the Software is
 furnished to do so, subject to the following conditions:

 The above copyright notice and this permission notice shall be included in all copies or
 substantial portions of the Software.

 THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING
 BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND
 NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM,
 DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.

 @licend  The above is the entire license notice for the JavaScript code in this file
*/
var NAVTREE =
[
  [ "protobuf-c-grpc2", "index.html", [
    [ "Requirements", "index.html#autotoc_md1", null ],
    [ "Building", "index.html#autotoc_md2", null ],
    [ "Options structs", "index.html#autotoc_md3", null ],
    [ "Building a server", "index.html#autotoc_md4", null ],
    [ "TLS and event loops", "index.html#autotoc_md5", null ],
    [ "Building a client", "index.html#autotoc_md6", null ],
    [ "Timeouts", "index.html#autotoc_md7", null ],
    [ "Per-call status, and waiting calls", "index.html#autotoc_md8", null ],
    [ "Keepalive and connection limits", "index.html#autotoc_md9", null ],
    [ "Threads", "index.html#autotoc_md10", null ],
    [ "Server reflection", "index.html#autotoc_md11", null ],
    [ "Authentication", "index.html#autotoc_md12", null ],
    [ "Metrics", "index.html#autotoc_md13", null ],
    [ "Calls, errors and streaming", "index.html#autotoc_md14", [
      [ "Files of messages", "index.html#autotoc_md15", null ]
    ] ],
    [ "Examples", "index.html#autotoc_md16", null ],
    [ "The gRPC guides", "index.html#autotoc_md17", null ],
    [ "Limitations", "index.html#autotoc_md18", null ],
    [ "License", "index.html#autotoc_md19", null ],
    [ "Authentication", "md_AUTH.html", [
      [ "Bearer Token Auth", "md_AUTH.html#autotoc_md21", null ],
      [ "Basic Auth", "md_AUTH.html#autotoc_md22", null ],
      [ "OAuth 2.0 (clients)", "md_AUTH.html#autotoc_md23", [
        [ "On the clouds", "md_AUTH.html#autotoc_md24", null ]
      ] ]
    ] ],
    [ "TLS and event loops", "md_TRANSPORTS.html", [
      [ "TLS with OpenSSL", "md_TRANSPORTS.html#autotoc_md26", null ],
      [ "TLS with GnuTLS", "md_TRANSPORTS.html#autotoc_md27", null ],
      [ "Mutual TLS and peer identity", "md_TRANSPORTS.html#autotoc_md28", [
        [ "Why a connection failed", "md_TRANSPORTS.html#autotoc_md29", null ],
        [ "Why a TLS connection failed", "md_TRANSPORTS.html#autotoc_md30", null ]
      ] ],
      [ "Without an event loop: the poll adapter", "md_TRANSPORTS.html#autotoc_md31", null ],
      [ "On epoll: the epoll adapter", "md_TRANSPORTS.html#autotoc_md32", null ],
      [ "On io_uring: the uring adapter", "md_TRANSPORTS.html#autotoc_md33", null ],
      [ "With protobuf-c-rpc: the dispatch adapter", "md_TRANSPORTS.html#autotoc_md34", null ],
      [ "With GLib: the GLib adapter", "md_TRANSPORTS.html#autotoc_md35", null ]
    ] ],
    [ "Threads", "md_THREADS.html", [
      [ "Waiting for a call", "md_THREADS.html#autotoc_md37", null ],
      [ "Deferring work, and blocking work", "md_THREADS.html#autotoc_md38", null ],
      [ "Answering from other threads", "md_THREADS.html#autotoc_md39", null ],
      [ "Running RPC in a thread you can ignore", "md_THREADS.html#autotoc_md40", null ]
    ] ],
    [ "Metrics", "md_METRICS.html", [
      [ "Printing a snapshot", "md_METRICS.html#autotoc_md42", null ],
      [ "Reading the counters", "md_METRICS.html#autotoc_md43", null ],
      [ "What is counted", "md_METRICS.html#autotoc_md44", null ],
      [ "Stats updaters", "md_METRICS.html#autotoc_md45", null ],
      [ "Timing", "md_METRICS.html#autotoc_md46", null ],
      [ "Threads", "md_METRICS.html#autotoc_md47", null ]
    ] ],
    [ "Benchmarks", "md_BENCHMARKS.html", [
      [ "Summary", "md_BENCHMARKS.html#autotoc_md49", null ],
      [ "Throughput", "md_BENCHMARKS.html#autotoc_md50", null ],
      [ "Details", "md_BENCHMARKS.html#autotoc_md51", null ],
      [ "Memory", "md_BENCHMARKS.html#autotoc_md52", null ],
      [ "How it was measured", "md_BENCHMARKS.html#autotoc_md53", null ],
      [ "What to read from it", "md_BENCHMARKS.html#autotoc_md54", null ],
      [ "Reproducing", "md_BENCHMARKS.html#autotoc_md55", null ]
    ] ],
    [ "Comparisons", "md_COMPARISONS.html", [
      [ "Source code", "md_COMPARISONS.html#autotoc_md57", null ],
      [ "Size on disk", "md_COMPARISONS.html#autotoc_md58", [
        [ "Compiled code", "md_COMPARISONS.html#autotoc_md59", null ]
      ] ],
      [ "Server memory", "md_COMPARISONS.html#autotoc_md60", null ],
      [ "Server CPU time per call", "md_COMPARISONS.html#autotoc_md61", null ],
      [ "Client memory and CPU time", "md_COMPARISONS.html#autotoc_md62", null ],
      [ "How to read this", "md_COMPARISONS.html#autotoc_md63", null ]
    ] ],
    [ "The gRPC guides, for protobuf-c-grpc2", "md_GUIDES__FOR__C.html", [
      [ "At a glance", "md_GUIDES__FOR__C.html#autotoc_md65", null ],
      [ "Authentication", "md_GUIDES__FOR__C.html#autotoc_md67", null ],
      [ "Benchmarking", "md_GUIDES__FOR__C.html#autotoc_md68", null ],
      [ "Cancellation", "md_GUIDES__FOR__C.html#autotoc_md69", null ],
      [ "Compression", "md_GUIDES__FOR__C.html#autotoc_md70", null ],
      [ "Custom Backend Metrics", "md_GUIDES__FOR__C.html#autotoc_md71", null ],
      [ "Custom Load Balancing Policies", "md_GUIDES__FOR__C.html#autotoc_md72", null ],
      [ "Custom Name Resolution", "md_GUIDES__FOR__C.html#autotoc_md73", null ],
      [ "Deadlines", "md_GUIDES__FOR__C.html#autotoc_md74", null ],
      [ "Debugging", "md_GUIDES__FOR__C.html#autotoc_md75", null ],
      [ "Error Handling", "md_GUIDES__FOR__C.html#autotoc_md76", null ],
      [ "Flow Control", "md_GUIDES__FOR__C.html#autotoc_md77", null ],
      [ "Graceful Shutdown", "md_GUIDES__FOR__C.html#autotoc_md78", null ],
      [ "Health Checking", "md_GUIDES__FOR__C.html#autotoc_md79", null ],
      [ "Interceptors", "md_GUIDES__FOR__C.html#autotoc_md80", null ],
      [ "Keepalive", "md_GUIDES__FOR__C.html#autotoc_md81", null ],
      [ "Metadata", "md_GUIDES__FOR__C.html#autotoc_md82", null ],
      [ "OpenTelemetry Metrics", "md_GUIDES__FOR__C.html#autotoc_md83", null ],
      [ "Performance Best Practices", "md_GUIDES__FOR__C.html#autotoc_md84", null ],
      [ "Reflection", "md_GUIDES__FOR__C.html#autotoc_md85", null ],
      [ "Request Hedging", "md_GUIDES__FOR__C.html#autotoc_md86", null ],
      [ "Retry", "md_GUIDES__FOR__C.html#autotoc_md87", null ],
      [ "Service Config", "md_GUIDES__FOR__C.html#autotoc_md88", null ],
      [ "Status Codes", "md_GUIDES__FOR__C.html#autotoc_md89", null ],
      [ "Wait-for-Ready", "md_GUIDES__FOR__C.html#autotoc_md90", null ],
      [ "A suggested order of work", "md_GUIDES__FOR__C.html#autotoc_md92", [
        [ "Since the review of November 2026", "md_GUIDES__FOR__C.html#autotoc_md93", null ]
      ] ]
    ] ],
    [ "Topics", "topics.html", "topics" ],
    [ "Data Structures", "annotated.html", [
      [ "Data Structures", "annotated.html", "annotated_dup" ],
      [ "Data Structure Index", "classes.html", null ],
      [ "Data Fields", "functions.html", [
        [ "All", "functions.html", "functions_dup" ],
        [ "Variables", "functions_vars.html", "functions_vars" ]
      ] ]
    ] ],
    [ "Files", "files.html", [
      [ "File List", "files.html", "files_dup" ],
      [ "Globals", "globals.html", [
        [ "All", "globals.html", "globals_dup" ],
        [ "Functions", "globals_func.html", null ],
        [ "Typedefs", "globals_type.html", null ],
        [ "Enumerations", "globals_enum.html", null ],
        [ "Enumerator", "globals_eval.html", null ],
        [ "Macros", "globals_defs.html", null ]
      ] ]
    ] ]
  ] ]
];

var NAVTREEINDEX =
[
"annotated.html",
"md_GUIDES__FOR__C.html#autotoc_md72",
"structProtobufCGrpc2ClientOptions.html#aa51274e426d7705aa76d40dff142f4ca",
"structProtobufCGrpc2____IdMap.html"
];

var SYNCONMSG = 'click to disable panel synchronisation';
var SYNCOFFMSG = 'click to enable panel synchronisation';