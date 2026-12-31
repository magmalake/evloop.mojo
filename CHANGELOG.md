# Changelog

## 0.3.0 - 2026-12-31

### Changed

- TLS comes from the [`tls`](https://github.com/magmalake/tls.mojo) package
  instead of evloop's own OpenSSL bindings. `evloop.tls` keeps its names and
  signatures, except that `TlsStream(...)` takes a `TlsConnector` or
  `TlsAcceptor`. A program built with `-I evloop.mojo/src` now needs
  `-I tls.mojo/src` too.
- A client session with an empty host name raises unless `verify=False`. It
  connected without checking the certificate's name.
- An encrypted private key is an error. OpenSSL asked for the password on the
  terminal.

### Added

- `TlsConnector` and `TlsAcceptor` also take settings made with the `tls`
  package, for ALPN, client certificates and TLS 1.3 only;
  `TlsStream.session()` tells what was negotiated.

### Fixed

- Writing to a TLS connection the peer has closed is an error on Linux too. It
  raised `SIGPIPE`, which ends a program that doesn't ignore it.

## 0.2.1 - 2026-12-27

### Fixed

- A forked process no longer uses the connections its parent left in an
  `HttpPool`, on which the two could read each other's responses. It opens its
  own (#12).

## 0.2.0 - 2026-12-26

- The C functions are declared in the
  [`libc`](https://github.com/magmalake/libc.mojo) package instead of here. A
  program that declares `send`, `recv`, `connect`, `poll`, `getaddrinfo`,
  `pthread_create` or the others with an `Int` where C has a pointer has to call
  `libc` too: Mojo allows one declaration of a C function in a program.

## 0.1.3 - 2026-12-26

### Fixed

- A connect attempt that times out counts as failed: `ConnectHost` and
  `HttpCall` go on to the next address, and the error says
  `timed out after N ms`. It was taken for a successful connect.
- `HttpCall` returns the answer of a server that replies and closes before the
  whole request is sent. It raised "Broken pipe".

## 0.1.2 - 2026-12-25

## 0.1.1 - 2026-12-21

### Changed

- Builds with pixi-build-mojo 0.3, pinned to `0.3.*`. The package stays a
  precompiled `.mojoc` (`pkg.format = "precompiled"`); 0.3 would otherwise
  ship the sources as a noarch package and reject `pkg.extra-args`.

- TLS: OpenSSL is loaded with `RTLD_NODELETE`, so it stays mapped for the
  life of the process. Dropping the last `TlsConnector` or `TlsAcceptor` freed
  its `SSL_CTX` through a function pointer after both libraries had been
  `dlclose`d, which crashed on macOS, where dyld unmaps them (#1).

## 0.1.0 - 2026-12-21

First published version (pixi-build-mojo): flare's reactor and poll-based
futures, by Ehsan M. Kermani, outside its HTTP server, with non-blocking TCP,
DNS, TLS over OpenSSL 3 loaded with `dlopen`, and an HTTP/1.1 client.

- CI: the tests on Linux for every PR and push to main, macOS nightly, and
  customs' import checks.
