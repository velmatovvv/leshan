/*******************************************************************************
 * Copyright (c) 2026 the Leshan contributors.
 *
 * This program and the accompanying materials are made available under the
 * terms of the Eclipse Public License v2.0 and Eclipse Distribution License v1.0
 * which accompany this distribution.
 *******************************************************************************/
package org.eclipse.leshan.transport.californium.client.est;

import static org.eclipse.leshan.transport.californium.est.EstProtocol.BOOTSTRAP;
import static org.eclipse.leshan.transport.californium.est.EstProtocol.CA_CERTS;
import static org.eclipse.leshan.transport.californium.est.EstProtocol.CERTS_ONLY;
import static org.eclipse.leshan.transport.californium.est.EstProtocol.ENROLL;
import static org.eclipse.leshan.transport.californium.est.EstProtocol.EST;
import static org.eclipse.leshan.transport.californium.est.EstProtocol.INITIAL_CERTIFICATE;
import static org.eclipse.leshan.transport.californium.est.EstProtocol.PKCS10;
import static org.eclipse.leshan.transport.californium.est.EstProtocol.REENROLL;
import static org.eclipse.leshan.transport.californium.est.EstProtocol.WELL_KNOWN;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.MessageDigest;
import java.security.cert.X509Certificate;
import java.security.spec.ECGenParameterSpec;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import org.eclipse.californium.core.coap.CoAP.ResponseCode;
import org.eclipse.californium.core.coap.Request;
import org.eclipse.californium.core.coap.Response;
import org.eclipse.californium.core.network.CoapEndpoint;
import org.eclipse.californium.elements.AddressEndpointContext;
import org.eclipse.californium.elements.config.Configuration;
import org.eclipse.californium.scandium.DTLSConnector;
import org.eclipse.californium.scandium.config.DtlsConfig;
import org.eclipse.californium.scandium.config.DtlsConfig.DtlsRole;
import org.eclipse.californium.scandium.config.DtlsConnectorConfig;
import org.eclipse.californium.scandium.dtls.CertificateType;
import org.eclipse.californium.scandium.dtls.pskstore.SinglePskStore;
import org.eclipse.californium.scandium.dtls.x509.SingleCertificateProvider;
import org.eclipse.californium.scandium.dtls.x509.StaticCertificateVerifier;
import org.eclipse.leshan.client.est.EstCredentialStore;
import org.eclipse.leshan.client.est.EstCredentials;
import org.eclipse.leshan.client.est.EstEnrollment;
import org.eclipse.leshan.client.est.EstEnrollmentException;
import org.eclipse.leshan.client.servers.ServerInfo;
import org.eclipse.leshan.core.SecurityMode;
import org.eclipse.leshan.core.util.Hex;
import org.eclipse.leshan.transport.californium.est.EstCertificates;

public final class CaliforniumEstEnrollment implements EstEnrollment {
    private static final long DEFAULT_RETRY_SECONDS = 30;
    private static final long REQUEST_TIMEOUT_MILLIS = 15_000;
    private static final String EST_PATH = "/" + WELL_KNOWN + "/" + EST + "/";

    private final EstCredentialStore store;
    private final Configuration configuration;
    private final X509Certificate[] bootstrapTrust;
    private final X509Certificate initialIssuer;
    private final X509Certificate operationalIssuer;
    private final Map<String, PendingRequest> pending = new HashMap<>();
    private String currentAccount;

    public CaliforniumEstEnrollment(EstCredentialStore store, Configuration configuration,
            X509Certificate[] bootstrapTrust, X509Certificate initialIssuer, X509Certificate operationalIssuer) {
        this.store = Objects.requireNonNull(store);
        this.configuration = new Configuration(configuration);
        this.bootstrapTrust = bootstrapTrust.clone();
        if (bootstrapTrust.length == 0) {
            throw new IllegalArgumentException("EST requires a bootstrap server trust anchor");
        }
        this.initialIssuer = Objects.requireNonNull(initialIssuer);
        this.operationalIssuer = Objects.requireNonNull(operationalIssuer);
    }

    @Override
    public synchronized EstCredentials acquire(String endpoint, ServerInfo bootstrap, ServerInfo management)
            throws EstEnrollmentException, InterruptedException {
        try {
            String alias = selectAccount(endpoint, bootstrap, management);
            EstCredentials operational = loadValid(alias, endpoint, operationalIssuer);
            if (operational != null) {
                return operational;
            }

            String initialAlias = alias + "-initial";
            EstCredentials initial = loadValid(initialAlias, endpoint, initialIssuer);
            if (initial == null) {
                if (bootstrap.secureMode == SecurityMode.X509) {
                    initial = new EstCredentials(bootstrap.privateKey, bootstrap.getX509ClientCertificates());
                    verifyStored(initial, endpoint, initialIssuer);
                } else if (bootstrap.secureMode == SecurityMode.PSK) {
                    CoapEndpoint connection = createEndpoint(bootstrap, null);
                    try {
                        initial = enroll(connection, bootstrap, "/" + BOOTSTRAP + "/" + INITIAL_CERTIFICATE, endpoint,
                                initialAlias, initialIssuer, Collections.emptyList(), null);
                    } finally {
                        connection.destroy();
                    }
                } else {
                    throw failure("EST initial provisioning requires a PSK or X.509 bootstrap account", null);
                }
            }

            CoapEndpoint connection = createEndpoint(bootstrap, initial);
            try {
                List<X509Certificate> cas = EstCertificates
                        .decodeCertsOnly(request(connection, bootstrap, EST_PATH + CA_CERTS, null).getPayload());
                if (!cas.contains(operationalIssuer)) {
                    throw new GeneralSecurityException("Unexpected operational issuing CA in EST response");
                }
                return enroll(connection, bootstrap, EST_PATH + ENROLL, endpoint, alias, operationalIssuer, cas, null);
            } finally {
                connection.destroy();
            }
        } catch (GeneralSecurityException | IOException e) {
            throw failure("Unable to acquire EST credentials", e);
        }
    }

    @Override
    public synchronized EstCredentials renew(String endpoint, ServerInfo bootstrap, ServerInfo management,
            EstCredentials current) throws EstEnrollmentException, InterruptedException {
        try {
            String alias = selectAccount(endpoint, bootstrap, management);
            CoapEndpoint connection = createEndpoint(bootstrap, current);
            try {
                return enroll(connection, bootstrap, EST_PATH + REENROLL, endpoint, alias, operationalIssuer,
                        Arrays.asList(current.getChain()), current);
            } finally {
                connection.destroy();
            }
        } catch (GeneralSecurityException | IOException e) {
            throw failure("Unable to renew EST credentials", e);
        }
    }

    private EstCredentials enroll(CoapEndpoint connection, ServerInfo bootstrap, String path, String endpoint,
            String alias, X509Certificate issuer, List<X509Certificate> ca, EstCredentials previous)
            throws GeneralSecurityException, IOException, InterruptedException, EstEnrollmentException {
        String requestId = alias + ":" + path;
        PendingRequest attempt = pending.get(requestId);
        if (attempt == null) {
            KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
            generator.initialize(new ECGenParameterSpec("secp256r1"));
            KeyPair keys = generator.generateKeyPair();
            attempt = new PendingRequest(keys, EstCertificates.createCsr(endpoint, keys));
            pending.put(requestId, attempt);
        }
        try {
            if (attempt.issued == null) {
                List<X509Certificate> response = EstCertificates
                        .decodeCertsOnly(request(connection, bootstrap, path, attempt.csr).getPayload());
                List<X509Certificate> certificates = new ArrayList<>(response);
                certificates.addAll(ca);
                X509Certificate[] verified = EstCertificates.verifyIssued(certificates, Collections.singleton(issuer),
                        endpoint, attempt.keys.getPublic());
                if (previous != null && !verified[0].getNotAfter().after(previous.getCertificate().getNotAfter())) {
                    throw new GeneralSecurityException("Renewed certificate does not extend the validity period");
                }
                attempt.issued = new EstCredentials(attempt.keys.getPrivate(), verified);
            }
        } catch (GeneralSecurityException e) {
            pending.remove(requestId);
            throw e;
        }
        store.save(alias, attempt.issued);
        pending.remove(requestId);
        return attempt.issued;
    }

    private EstCredentials loadValid(String alias, String endpoint, X509Certificate issuer)
            throws GeneralSecurityException, IOException {
        EstCredentials credentials = store.load(alias);
        if (credentials == null || !credentials.getCertificate().getNotAfter().toInstant().isAfter(Instant.now())) {
            return null;
        }
        verifyStored(credentials, endpoint, issuer);
        return credentials;
    }

    private static void verifyStored(EstCredentials credentials, String endpoint, X509Certificate issuer)
            throws GeneralSecurityException {
        X509Certificate leaf = credentials.getCertificate();
        EstCertificates.verifyClientChain(leaf, Arrays.asList(credentials.getChain()), Collections.singleton(issuer),
                endpoint, leaf.getPublicKey());
    }

    private CoapEndpoint createEndpoint(ServerInfo bootstrap, EstCredentials credentials) throws IOException {
        DtlsConnectorConfig.Builder dtls = new DtlsConnectorConfig.Builder(configuration);
        dtls.setAddress(new InetSocketAddress(0));
        dtls.set(DtlsConfig.DTLS_ROLE, DtlsRole.CLIENT_ONLY);
        dtls.set(DtlsConfig.DTLS_USE_SERVER_NAME_INDICATION, true);
        dtls.set(DtlsConfig.DTLS_VERIFY_SERVER_CERTIFICATES_SUBJECT, true);
        if (credentials == null) {
            dtls.setPskStore(new SinglePskStore(bootstrap.pskId, bootstrap.pskKey));
        } else {
            dtls.setCertificateIdentityProvider(
                    new SingleCertificateProvider(credentials.getKey(), credentials.getChain(), CertificateType.X_509));
            dtls.setCertificateVerifier(StaticCertificateVerifier.builder().setTrustedCertificates(bootstrapTrust)
                    .setSupportedCertificateTypes(Collections.singletonList(CertificateType.X_509)).build());
        }

        CoapEndpoint endpoint = new CoapEndpoint.Builder().setConfiguration(configuration)
                .setConnector(new DTLSConnector(dtls.build())).build();
        try {
            endpoint.start();
            return endpoint;
        } catch (IOException | RuntimeException e) {
            endpoint.destroy();
            throw e;
        }
    }

    private Response request(CoapEndpoint connection, ServerInfo bootstrap, String path, byte[] csr)
            throws IOException, InterruptedException, EstEnrollmentException {
        URI target = bootstrap.getFullUri();
        Request request = csr == null ? Request.newGet() : Request.newPost();
        try {
            request.setURI(new URI("coaps", null, target.getHost(), target.getPort(), path, null, null));
        } catch (URISyntaxException e) {
            throw new IOException("Invalid EST URI", e);
        }
        if (bootstrap.sni != null) {
            request.setDestinationContext(new AddressEndpointContext(bootstrap.getAddress(), bootstrap.sni, null));
        }
        request.getOptions().setAccept(CERTS_ONLY);
        if (csr != null) {
            request.getOptions().setContentFormat(PKCS10);
            request.setPayload(csr);
        }
        try {
            Response response = request.send(connection).waitForResponse(REQUEST_TIMEOUT_MILLIS);
            if (response == null) {
                throw failure("EST response timed out", request.getSendError());
            }
            if (response.getCode() == ResponseCode.SERVICE_UNAVAILABLE) {
                throw new EstEnrollmentException("EST service temporarily unavailable",
                        response.getOptions().getMaxAge(), null);
            }
            ResponseCode expected = csr == null ? ResponseCode.CONTENT : ResponseCode.CHANGED;
            if (response.getCode() != expected || response.getOptions().getContentFormat() != CERTS_ONLY) {
                throw failure("Unexpected EST response " + response.getCode(), null);
            }
            return response;
        } finally {
            if (request.getResponse() == null) {
                request.cancel();
            }
        }
    }

    private String selectAccount(String endpoint, ServerInfo bootstrap, ServerInfo management)
            throws GeneralSecurityException {
        String account = String.join("\n", endpoint, bootstrap.getFullUri().toString(),
                Long.toString(management.serverId), management.getFullUri().toString());
        byte[] digest = MessageDigest.getInstance("SHA-256").digest(account.getBytes(StandardCharsets.UTF_8));
        String alias = Hex.encodeHexString(digest);
        if (!alias.equals(currentAccount)) {
            pending.clear();
            currentAccount = alias;
        }
        return alias;
    }

    private static EstEnrollmentException failure(String message, Throwable cause) {
        return new EstEnrollmentException(message, DEFAULT_RETRY_SECONDS, cause);
    }

    private static final class PendingRequest {
        final KeyPair keys;
        final byte[] csr;
        EstCredentials issued;

        PendingRequest(KeyPair keys, byte[] csr) {
            this.keys = keys;
            this.csr = csr;
        }
    }
}
