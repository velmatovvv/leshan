# LwM2M EST with Vault PKI

Enable certificate mode with EST (Security Mode 4) for a device management account. The Java client starts with its existing PSK bootstrap account and uses a separate device-generated key for each certificate profile.

| Resource | DTLS client identity | Purpose |
| --- | --- | --- |
| `POST /bootstrap/x509` | Device PSK | Leshan provisioning resource that issues the initial X.509 certificate |
| `GET /.well-known/est/crts` | Initial X.509 | Retrieve the operational CA chain |
| `POST /.well-known/est/sen` | Initial X.509 | Issue the operational client certificate |
| `POST /.well-known/est/sren` | Operational X.509 | Renew the operational client certificate using a new local key |

POSTs take binary DER PKCS#10 (CoAP Content-Format 286). Successful POSTs return 2.04 and binary certs-only PKCS#7 (Content-Format 281). The initial provisioning response can include the issuing chain. EST enroll and re-enroll return the leaf. The certificate profile uses one CN equal to the authorized endpoint name, ECDSA client keys, and no SAN. The Java client uses P-256.

## Vault

Configure separate issuers and roles for initial and operational certificates. Give both roles the `clientAuth` extended key usage and digital signature key usage, and preserve the CSR CN. Limit names to the device names or namespace authorized for rollout. Use `server_flag=false` and `use_csr_sans=false` on these client roles. The operational issuer is the trust anchor at the management server. The bootstrap server needs both issuers for EST client authentication.

Example roles for one device, assuming the PKI engine and both issuers already exist:

```sh
vault write pki/roles/initial-device issuer_ref=initial-issuer \
  allowed_domains=est-device allow_bare_domains=true allow_localhost=false allow_ip_sans=false \
  key_type=ec key_bits=256 use_csr_sans=false server_flag=false client_flag=true key_usage=DigitalSignature ttl=1h max_ttl=24h

vault write pki/roles/operational-device issuer_ref=operational-issuer \
  allowed_domains=est-device allow_bare_domains=true allow_localhost=false allow_ip_sans=false \
  key_type=ec key_bits=256 use_csr_sans=false server_flag=false client_flag=true key_usage=DigitalSignature ttl=720h max_ttl=720h
```

Configure Vault Agent auto-auth with a file sink readable by the Leshan process. Attach a policy granting `update` only on `pki/sign/initial-device` and `pki/sign/operational-device`. Leshan reads the Agent sink on each request. Export the two issuing certificates for Leshan's trust configuration.

## Bootstrap Server and client

Save these properties next to the files they reference, or use absolute file paths.

```properties
# bootstrap-est.properties
vault.address=https://vault.example.net:8200
vault.mount=pki
vault.token-file=/run/vault-agent/token
# Set vault.tls-ca if Vault TLS needs a CA outside the Java trust store.
vault.tls-ca=vault-tls-ca.pem
initial.role=initial-device
initial.issuer=initial-issuer
initial.ca=initial-ca.pem
operational.role=operational-device
operational.issuer=operational-issuer
operational.ca=operational-ca.pem
endpoints=est-device
```

```properties
# client-est.properties
bootstrap.ca=bootstrap-server-ca.pem
initial.ca=initial-ca.pem
operational.ca=operational-ca.pem
credentials=est-device.p12
password-env=LESHAN_EST_STORE_PASSWORD
```

Build the demos from the repository root with:

```sh
mvn -pl leshan-demo-bsserver,leshan-demo-server,leshan-demo-client -am -DskipTests package
```

Use a separate working directory for each demo server and the client. The following commands assume `BS_JAR`, `DM_JAR`, `CLIENT_JAR` and `CONFIG_DIR` hold absolute paths. The two servers use their own TLS identities. The bootstrap server certificate must identify the hostname or IP used by the client.

```sh
java -jar "$BS_JAR" --coap-port 5783 --coaps-port 5784 --web-host 127.0.0.1 --web-port 8080 \
  -xcert "$CONFIG_DIR/bootstrap-server.pem" -xprik "$CONFIG_DIR/bootstrap-server.pk8" \
  -ts "$CONFIG_DIR/est-client-issuers" --est-config "$CONFIG_DIR/bootstrap-est.properties"

java -jar "$DM_JAR" --coap-port 5683 --coaps-port 5684 --web-host 127.0.0.1 --web-port 8081 \
  -xcert "$CONFIG_DIR/management-server.pem" -xprik "$CONFIG_DIR/management-server.pk8" \
  -ts "$CONFIG_DIR/operational-ca.der"
```

`est-client-issuers/` contains the initial and operational issuing certificates as separate DER files. Export both server private keys as unencrypted PKCS#8 DER files for the demo CLI. At the Bootstrap Server, add the endpoint's PSK credentials and its bootstrap configuration. At the management server, add an X.509 security entry for the same endpoint. The web APIs below target the local demos.

```sh
curl -fsS -X PUT http://127.0.0.1:8081/api/security/clients \
  -H 'Content-Type: application/json' \
  --data '{"endpoint":"est-device","tls":{"mode":"x509"}}'

# Export DEVICE_PSK_HEX with the device's individual hexadecimal PSK.
bootstrap_json="$(mktemp)"
python3 - "$CONFIG_DIR/management-server.der" <<'PY' > "$bootstrap_json"
import base64, json, os, pathlib, sys
key = bytes.fromhex(os.environ["DEVICE_PSK_HEX"])
psk = base64.b64encode(key).decode()
cert = base64.b64encode(pathlib.Path(sys.argv[1]).read_bytes()).decode()
print(json.dumps({
    "servers": {"0": {"shortId": 123}},
    "security": {
        "0": {"uri": "coaps://127.0.0.1:5784", "bootstrapServer": True, "securityMode": "PSK",
              "publicKeyOrId": base64.b64encode(b"est-device-psk").decode(), "secretKey": psk},
        "1": {"uri": "coaps://127.0.0.1:5684", "serverId": 123,
              "securityMode": "EST", "serverPublicKey": cert}
    }
}))
PY

printf '{"endpoint":"est-device","tls":{"mode":"psk","details":{"identity":"est-device-psk","key":"%s"}}}' \
  "$DEVICE_PSK_HEX" | curl -fsS -X PUT http://127.0.0.1:8080/api/security/clients \
  -H 'Content-Type: application/json' --data-binary @-

curl -fsS -X POST http://127.0.0.1:8080/api/bootstrap/est-device \
  -H 'Content-Type: application/json' --data-binary "@$bootstrap_json"
rm "$bootstrap_json"

# Export LESHAN_EST_STORE_PASSWORD from your secret source first.
java -jar "$CLIENT_JAR" --bootstrap --server-url coaps://127.0.0.1:5784 --endpoint-name est-device \
  --psk-identity est-device-psk --psk-key "$DEVICE_PSK_HEX" \
  --est-config "$CONFIG_DIR/client-est.properties"
```

Use the same IP in the bootstrap JSON and client command for this loopback example. Convert the management server PEM to DER with `openssl x509 -in management-server.pem -outform DER -out management-server.der`. Keep the PSK and generated PKCS#12 in a private directory and limit demo APIs to the test host.

The client schedules renewal when the remaining lifetime reaches the smaller of seven days and 20% of the certificate's total lifetime. Temporary enrollment failures preserve the active connection and retry with the same CSR. On restart a client with a valid stored certificate reuses it after obtaining its management account configuration.

## Integrating another CA

Implement `org.eclipse.leshan.bsserver.est.CertificateAuthority` and supply it to `EstResources`. Configure the resource with the pinned initial and operational issuers and the endpoints allowed to enroll, then use `CaliforniumBootstrapServerEndpointsProvider.Builder.setEstResources`. A CA adapter handles signing and CA retrieval. Leshan verifies device identity, the CSR, and the returned certificates.

The integration suite exercises CoAPS initial provisioning, enrollment, renewal and ordinary secure bootstrap. The Vault module also has an opt-in test using a TLS-enabled Vault with the two example roles and an Agent token file. Set `LESHAN_TEST_VAULT_ADDRESS`, `LESHAN_TEST_VAULT_TLS_CA` and `LESHAN_TEST_VAULT_TOKEN_FILE` when running `VaultPkiCertificateAuthorityTest`.
