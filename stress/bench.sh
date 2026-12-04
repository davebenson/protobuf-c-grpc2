#!/bin/sh
# The runs of BENCHMARKS.md, in the image of stress/compare (which
# run-docker.sh builds):
#
#   docker run --rm --network host --ulimit nofile=8192:8192 grpc2-compare stress/bench.sh
set -e
b=/tmp/bench
cmake -S . -B $b -DCMAKE_BUILD_TYPE=Release >/tmp/cmake.log
cmake --build $b -j"$(nproc)" --target stress-epoll stress-rust stress-go >/tmp/build.log

impl() {
	case $1 in
	rust) echo "exec:$b/stress-rust/release/stress-rust" ;;
	go) echo "exec:$b/stress-go" ;;
	*) echo "$1" ;;
	esac
}
# server:client
for pair in c:c c:cpp cpp:c cpp:cpp c:rust rust:c rust:rust c:go go:c go:go; do
	for run in 1 2 3; do
		echo "== server=${pair%:*} client=${pair#*:} run=$run"
		$b/stress-epoll -n 4 -p 32 -r 250000 -m lookup -f stress/addresses.tsv \
			-g 100000000 -S "$(impl "${pair%:*}")" -C "$(impl "${pair#*:}")"
	done
done
