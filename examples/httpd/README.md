# httpd example

A static file HTTP/1.1 server built on Betelgeuse. It is the first example
that uses both halves of the I/O interface at once: `betelgeuse-http` speaks
HTTP on the socket, and the example supplies the files, read from disk with
`stat` and `pread` one completion at a time.

## Run

```sh
cargo run --example httpd -- [ROOT] [ADDR]
```

`ROOT` is the directory to serve and defaults to the [`www/`](www) directory
next to this file. `ADDR` defaults to `127.0.0.1:8080`.

## Smoke test

Open <http://127.0.0.1:8080/> in a browser, or:

```sh
curl -i http://127.0.0.1:8080/
```

## What it does

- `GET` and `HEAD`; anything else is answered with `405`.
- A target that ends in `/` serves the `index.html` inside it. A directory
  named without the trailing `/` is redirected to the same path with one.
- `Content-Type` is picked from the file extension.
- Files are streamed in 64 KiB chunks. The next chunk is not read until the
  socket has taken the previous one, so a connection buffers at most one chunk
  however large the file is and however slowly the client reads.
- Requests are confined to the document root: the path is percent-decoded
  first, and any `..` segment is refused with `400`.

Keep-alive, pipelining, request parsing, and response framing come from
[`Serve`](../../http/serve.rs) in `betelgeuse-http`.

## How it is put together

| File | Role |
|---|---|
| [`resource.rs`](resource.rs) | Maps a request target to a path under the root, and picks content types. Pure, so it is unit-tested without a socket or a file. |
| [`connection.rs`](connection.rs) | The per-connection state machine. It takes each request from `Serve`, opens the file it names, and feeds the file to the response a chunk at a time. |
| [`server.rs`](server.rs) | Owns the listener and a fixed-capacity slab of 1024 connections, and steps each of them every tick. |

## Tests

```sh
cargo test --example httpd
```

The end-to-end tests in [`tests.rs`](tests.rs) start a real server on a
loopback socket and run the client on the same thread, polling it between
calls to `server.step()` and `io_loop.step()`.

## Limits

This is an example, not a production server.

- No TLS, no HTTP/2, no range requests, no conditional requests, no
  compression, no directory listings.
- No timeouts. The I/O interface has no timers yet, so an idle or stalled
  client keeps its connection slot until it disconnects.
- Symbolic links are followed, so a link inside the root can point outside it.
- Opening a file is a synchronous call in the I/O interface; the reads are not.
