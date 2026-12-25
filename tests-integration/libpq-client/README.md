# libpq-client

A simple PostgreSQL client built using libpq.

## Building

Prerequisites:
- libpq development library (e.g., `libpq-dev` on Debian/Ubuntu, `postgresql-devel` on CentOS/RHEL)

Build:
```bash
make
```

Clean:
```bash
make clean
```

## Usage

Start the pgwire integration server in another terminal from `tests-integration/test-server` with `cargo run`. Then run with the default connection string:
```bash
./client
```

Run with custom connection string:
```bash
./client "host=127.0.0.1 port=5432 dbname=testdb user=postgres password=pencil sslmode=disable"
```

The client checks queries, binary COPY OUT, COPY BOTH, and prepared statements.
`COPY BOTH` is a test-server command, not PostgreSQL SQL syntax. The test checks
server-first delivery, a byte-for-byte binary echo, a final frame after the client
sends CopyDone, command completion, and reuse of the same connection.
