#!/bin/bash
set -e

cd tests-integration

## start test server
pushd test-server
cargo build
../../target/debug/test-server &
popd

## PROXY protocol: haproxy (v2 on 15432, v1 on 15433) in front of the
## proxy-aware listener on 5433
haproxy -f haproxy.cfg &
HAPROXY_PID=$!
trap 'kill $HAPROXY_PID 2>/dev/null || true' EXIT
for i in $(seq 1 50); do
    kill -0 $HAPROXY_PID 2>/dev/null && (exec 3<>/dev/tcp/127.0.0.1/15433) 2>/dev/null && break
    sleep 0.1
done
kill -0 $HAPROXY_PID 2>/dev/null || { echo "haproxy failed to start"; exit 1; }
conninfo() {
    psql "host=127.0.0.1 port=$1 user=postgres password=pencil dbname=localdb $2" -At -v ON_ERROR_STOP=1 -c "SELECT conninfo"
}
check_proxied() { # port expected-header-prefix extra-conninfo
    line=$(conninfo "$1" "$3")
    echo "$1 $3 -> $line"
    client=${line%%|*}; rest=${line#*|}; proxy=${rest%%|*}; header=${rest#*|}
    [ -n "$proxy" ] && [ "$client" != "$proxy" ] && [[ "$header" == "$2"* ]]         || { echo "FAIL: expected a $2 proxied connection on $1, got '$line'"; exit 1; }
}

# direct: no proxy
line=$(conninfo 5432 "")
echo "5432 -> $line"
[[ "$line" == *"||" ]] || { echo "FAIL: expected no proxy on 5432, got '$line'"; exit 1; }
# through haproxy: client and proxy addresses differ, header as sent by haproxy
for extra in "sslmode=disable" "sslmode=require" "sslmode=require sslnegotiation=direct"; do
    check_proxied 15432 "PROXY v2" "$extra"
    check_proxied 15433 "PROXY v1" "$extra"
done
# without a header, the proxy listener rejects the connection
if conninfo 5433 "" >/dev/null 2>&1; then
    echo "FAIL: a connection without PROXY header must be rejected on 5433"; exit 1
fi

## run rust-client
pushd rust-client
cargo run
popd

## run python-clients
pushd python
python client2.py
python client3.py
popd

### jdbc
pushd jdbc
bb test.bb
jbang test.java
popd

### node
pushd nodejs
npm install
npm run test
popd

### golang
pushd go
go run client.go
popd

### c, libpq
pushd libpq-client/
make
./client
popd
