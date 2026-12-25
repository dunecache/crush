# Test fixtures

## Vertex test keys (`vertex_test_private.pem`, `vertex_test_rsa_pub.der`)

These two files are one throwaway RSA-2048 keypair generated once for
tests with:

```sh
openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -pkeyopt rsa_keygen_pubexp:65537 -out vertex_test_private.pem
openssl rsa -in vertex_test_private.pem -RSAPublicKey_out -outform DER -out vertex_test_rsa_pub.der
```

(ring 0.17 has no key-generation API, so the pair is embedded instead
of generated per test run.)

`vertex_test_private.pem` is a **test-only fake credential**: it signs
the fixture JWT assertions in the `google_provider` unit tests and the
`provider_http` mock token-endpoint tests. It protects nothing, belongs
to no Google account, and must never be used anywhere else. The `.der`
file is the matching public key (RSAPublicKey SEQUENCE DER) used to
verify those signatures the way Google's token endpoint would.
