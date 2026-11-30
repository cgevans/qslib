# qslib-core

Rust SCPI commands, parsers, and connection handling for QuantStudio qPCR
instruments. Most applications should use the higher-level `qslib` crate or
the `qslib-server` HTTP service.

The crate has no default features. Enable `tls` for direct TLS connections, or
`python` when building the QSLib Python extension. Without `tls`, the only
connection functions are `QSConnection::connect_tcp` and
`QSConnection::connect_server_tunnel`.

Licensed under the EUPL-1.2.
