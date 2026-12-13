#!/bin/sh
# Run etcd in a container and exercise etcd-client against it: unary calls
# (put, get, delete), a prefix range, a watch (a bidirectional stream) that
# sees later writes, and a lease kept alive (another one).
#
# usage: smoke-test.sh [path/to/etcd-client]      (default ./examples/etcd/etcd-client)
# environment: ETCD_IMAGE (default quay.io/coreos/etcd:v3.5.17)
#
# Exits 77 ("skipped", as automake and ctest are told) if there is no docker
# or the image cannot be had, so that a machine without them still passes.
client=${1:-./examples/etcd/etcd-client}
image=${ETCD_IMAGE:-quay.io/coreos/etcd:v3.5.17}
name=grpc2-etcd-test-$$
dir=$(mktemp -d)
wpid=

cleanup() {
	[ -n "$wpid" ] && kill $wpid 2>/dev/null
	docker rm -f "$name" >/dev/null 2>&1
	rm -rf "$dir"
}
trap cleanup EXIT

skip() { echo "etcd smoke-test: skipped: $*" >&2; exit 77; }
fail() {
	echo "etcd smoke-test: FAILED: $*" >&2
	for f in "$dir"/*; do echo "--- $f" >&2; cat "$f" >&2; done
	docker logs "$name" 2>&1 | tail -20 >&2
	exit 1
}

command -v docker >/dev/null 2>&1 || skip "no docker"
docker info >/dev/null 2>&1 || skip "the docker daemon is not running"
docker image inspect "$image" >/dev/null 2>&1 || docker pull -q "$image" >/dev/null 2>&1 ||
	skip "cannot pull $image"

# the client API, on a port docker chooses (cleartext HTTP/2, etcd's default)
docker run -d --rm --name "$name" -p 127.0.0.1::2379 "$image" etcd \
	--listen-client-urls http://0.0.0.0:2379 \
	--advertise-client-urls http://127.0.0.1:2379 >/dev/null || skip "cannot start $image"
port=$(docker port "$name" 2379/tcp | head -1 | sed 's/.*://')
[ -n "$port" ] || fail "no port"
c="$client -p $port"

# wait for it to answer
i=0
until $c put probe 1 >/dev/null 2>&1; do
	i=$((i + 1))
	[ $i -le 60 ] || fail "etcd did not come up"
	sleep 0.5
done

expect() {	# expect LABEL WANT GOT
	[ "$2" = "$3" ] || fail "$1: wanted [$2], got [$3]"
}

# ---- unary: put, get, delete ----
expect "put" "OK" "$($c put greeting hello)"
expect "get" "greeting=hello" "$($c get greeting)"
expect "get of a missing key" "" "$($c get nothing-here)"
$c put app/a 1 >/dev/null; $c put app/b 2 >/dev/null; $c put other/x 3 >/dev/null
expect "get --prefix" "app/a=1
app/b=2" "$($c get app/ --prefix)"
expect "del --prefix" "deleted 2" "$($c del app/ --prefix)"
expect "del" "deleted 1" "$($c del other/x)"
expect "get after del" "" "$($c get app/ --prefix)"

# ---- watch: a bidirectional stream, which sees what is written meanwhile ----
$c watch w/ --prefix 3 >"$dir/watch.out" 2>"$dir/watch.err" &
wpid=$!
i=0
until grep -q '^created$' "$dir/watch.out" 2>/dev/null; do
	i=$((i + 1))
	[ $i -le 40 ] || fail "the watch was not created"
	sleep 0.25
done
$c put w/one 1 >/dev/null
$c put w/two 2 >/dev/null
$c del w/one >/dev/null
wait $wpid || fail "watch exited with an error"
wpid=
expect "watch" "created
PUT w/one=1
PUT w/two=2
DELETE w/one" "$(cat "$dir/watch.out")"

# ---- a lease, kept alive on a bidirectional stream, and a key tied to it ----
lease=$($c lease-grant 30 | awk '{print $2}')
[ -n "$lease" ] || fail "no lease"
expect "put with a lease" "OK" "$($c put leased value "$lease")"
$c keepalive "$lease" 2 >"$dir/keepalive.out" || fail "keepalive"
n=$(grep -c '^ttl ' "$dir/keepalive.out")
expect "keepalive answers" "2" "$n"
expect "the leased key" "leased=value" "$($c get leased)"

# ---- an error: a lease that does not exist ----
if $c keepalive 1 1 >"$dir/bad.out" 2>"$dir/bad.err"; then
	grep -q '^ttl 0$' "$dir/bad.out" || fail "keepalive of a missing lease should say ttl 0"
fi

echo "etcd smoke-test: ok"
