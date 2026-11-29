# Test-only HTTPS identity

The snapshot-dispatch test trusts the bundled CA, verifies `localhost` and uses
TLS 1.3 with HTTP/1.1 and no client certificate. Its receiver records request
bytes and returns synthetic catalogue responses. The PEMs originate in the
LO GNAP client's test fixtures. The private key is public test material.
Use a separately provisioned CA and identity for deployment.
