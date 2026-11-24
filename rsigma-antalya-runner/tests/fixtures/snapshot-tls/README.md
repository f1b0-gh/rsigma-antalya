# Test-only HTTPS identity

These three PEM files are copied byte-for-byte from
`lo-boundaries/crates/lo-gnap/client/tests/fixtures/` to make the adapter's TLS test
self-contained when CI restores LO's source-only build archive. The private key
is public fixture material. Never use this CA or identity for deployment.

The test supplies this CA explicitly, verifies `localhost`, uses TLS 1.3 and
HTTP/1.1, and requests no client certificate or WIC. The receiver records request
bytes and supplies synthetic catalogue responses; it does not issue GNAP grants
or implement the production resource-admission policy.
