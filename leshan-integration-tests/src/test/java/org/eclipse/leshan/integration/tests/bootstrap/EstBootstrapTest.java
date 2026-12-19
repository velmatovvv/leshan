/*******************************************************************************
 * Copyright (c) 2026 the Leshan contributors.
 *
 * This program and the accompanying materials are made available under the
 * terms of the Eclipse Public License v2.0 and Eclipse Distribution License v1.0
 * which accompany this distribution.
 *******************************************************************************/
package org.eclipse.leshan.integration.tests.bootstrap;

import static org.eclipse.leshan.integration.tests.util.BootstrapConfigTestBuilder.givenBootstrapConfig;
import static org.eclipse.leshan.integration.tests.util.Credentials.GOOD_PSK_ID;
import static org.eclipse.leshan.integration.tests.util.Credentials.GOOD_PSK_KEY;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigInteger;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.PublicKey;
import java.security.cert.X509Certificate;
import java.security.spec.ECGenParameterSpec;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import org.bouncycastle.asn1.x500.X500Name;
import org.bouncycastle.asn1.x509.BasicConstraints;
import org.bouncycastle.asn1.x509.ExtendedKeyUsage;
import org.bouncycastle.asn1.x509.Extension;
import org.bouncycastle.asn1.x509.GeneralName;
import org.bouncycastle.asn1.x509.GeneralNames;
import org.bouncycastle.asn1.x509.KeyPurposeId;
import org.bouncycastle.asn1.x509.KeyUsage;
import org.bouncycastle.cert.jcajce.JcaX509CertificateConverter;
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;
import org.eclipse.californium.core.coap.CoAP.ResponseCode;
import org.eclipse.californium.core.coap.Request;
import org.eclipse.californium.core.coap.Response;
import org.eclipse.californium.core.config.CoapConfig;
import org.eclipse.californium.core.network.CoapEndpoint;
import org.eclipse.californium.elements.config.Configuration;
import org.eclipse.californium.scandium.DTLSConnector;
import org.eclipse.californium.scandium.config.DtlsConfig;
import org.eclipse.californium.scandium.config.DtlsConfig.DtlsRole;
import org.eclipse.californium.scandium.config.DtlsConnectorConfig;
import org.eclipse.californium.scandium.dtls.pskstore.SinglePskStore;
import org.eclipse.leshan.bsserver.BootstrapConfig;
import org.eclipse.leshan.bsserver.est.CertificateAuthority;
import org.eclipse.leshan.bsserver.est.CertificateAuthorityException;
import org.eclipse.leshan.client.est.EstCredentialStore;
import org.eclipse.leshan.client.est.EstCredentials;
import org.eclipse.leshan.core.SecurityMode;
import org.eclipse.leshan.core.endpoint.Protocol;
import org.eclipse.leshan.integration.tests.util.LeshanTestBootstrapServer;
import org.eclipse.leshan.integration.tests.util.LeshanTestBootstrapServerBuilder;
import org.eclipse.leshan.integration.tests.util.LeshanTestClient;
import org.eclipse.leshan.integration.tests.util.LeshanTestClientBuilder;
import org.eclipse.leshan.integration.tests.util.LeshanTestServer;
import org.eclipse.leshan.integration.tests.util.LeshanTestServerBuilder;
import org.eclipse.leshan.server.registration.Registration;
import org.eclipse.leshan.servers.security.InMemorySecurityStore;
import org.eclipse.leshan.servers.security.SecurityInfo;
import org.eclipse.leshan.transport.californium.bsserver.endpoint.CaliforniumBootstrapServerEndpointsProvider;
import org.eclipse.leshan.transport.californium.bsserver.endpoint.coaps.CoapsBootstrapServerProtocolProvider;
import org.eclipse.leshan.transport.californium.bsserver.est.EstResources;
import org.eclipse.leshan.transport.californium.client.endpoint.CaliforniumClientEndpointsProvider;
import org.eclipse.leshan.transport.californium.client.endpoint.coaps.CoapsClientProtocolProvider;
import org.eclipse.leshan.transport.californium.client.est.CaliforniumEstEnrollment;
import org.eclipse.leshan.transport.californium.est.EstCertificates;
import org.eclipse.leshan.transport.californium.est.EstProtocol;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class EstBootstrapTest {
    private static final String ENDPOINT = "est-device";
    private static final InetAddress LOOPBACK = InetAddress.getLoopbackAddress();
    private static final AtomicInteger SERIAL = new AtomicInteger();

    private final Map<String, EstCredentials> credentials = new ConcurrentHashMap<>();
    private final EstCredentialStore store = new EstCredentialStore() {
        @Override
        public EstCredentials load(String alias) {
            return credentials.get(alias);
        }

        @Override
        public void save(String alias, EstCredentials value) {
            credentials.put(alias, value);
        }
    };

    private TestCa authority;
    private LeshanTestBootstrapServer bootstrap;
    private LeshanTestServer management;
    private LeshanTestClient client;
    private X509Certificate serverCert;
    private Configuration clientConfiguration;

    @BeforeEach
    void startServers() throws Exception {
        authority = new TestCa();
        KeyPair serverKey = keyPair();
        serverCert = certificate(new X500Name("CN=localhost"), serverKey, new X500Name("CN=localhost"),
                serverKey.getPublic(), false, true, Instant.now().minusSeconds(10), Instant.now().plusSeconds(3600));

        CaliforniumBootstrapServerEndpointsProvider.Builder provider = new CaliforniumBootstrapServerEndpointsProvider.Builder(
                new CoapsBootstrapServerProtocolProvider());
        provider.addEndpoint(new InetSocketAddress(LOOPBACK, 0), Protocol.COAPS);
        Configuration blockwise = provider.createDefaultConfiguration();
        blockwise.set(CoapConfig.MAX_MESSAGE_SIZE, 128);
        blockwise.set(CoapConfig.PREFERRED_BLOCK_SIZE, 64);
        provider.setConfiguration(blockwise);
        provider.setEstResources(
                new EstResources(authority, authority.initial, authority.operational, Collections.singleton(ENDPOINT)));

        LeshanTestBootstrapServerBuilder builder = LeshanTestBootstrapServerBuilder.givenBootstrapServer()
                .with(new InMemorySecurityStore()).using(serverCert, serverKey.getPrivate())
                .trusting(authority.initial, authority.operational);
        builder.setEndpointsProviders(provider.build());
        bootstrap = builder.build();
        bootstrap.getEditableSecurityStore().add(SecurityInfo.newPreSharedKeyInfo(ENDPOINT, GOOD_PSK_ID, GOOD_PSK_KEY));
        bootstrap.getEditableSecurityStore().add(SecurityInfo.newPreSharedKeyInfo("other-device", "other",
                new byte[] { 1, 2, 3, 4, 5, 6, 7, 8, 1, 2, 3, 4, 5, 6, 7, 8 }));
        bootstrap.start();

        InMemorySecurityStore managementSecurity = new InMemorySecurityStore();
        management = LeshanTestServerBuilder.givenServer().with("Californium").using(Protocol.COAPS)
                .actingAsServerOnly().with(managementSecurity).using(serverCert, serverKey.getPrivate())
                .trusting(authority.operational).build();
        managementSecurity.add(SecurityInfo.newX509CertInfo(ENDPOINT));
        management.start();
        BootstrapConfig config = givenBootstrapConfig().adding(Protocol.COAPS, bootstrap, GOOD_PSK_ID, GOOD_PSK_KEY)
                .adding(Protocol.COAPS, management).build();
        BootstrapConfig.ServerSecurity server = config.security.get(1);
        server.securityMode = SecurityMode.EST;
        server.serverPublicKey = serverCert.getEncoded();
        bootstrap.getConfigStore().add(ENDPOINT, config);

        clientConfiguration = new CaliforniumClientEndpointsProvider.Builder(new CoapsClientProtocolProvider())
                .createDefaultConfiguration();
        clientConfiguration.set(CoapConfig.MAX_MESSAGE_SIZE, 128);
        clientConfiguration.set(CoapConfig.PREFERRED_BLOCK_SIZE, 64);
    }

    @AfterEach
    void stopServers() throws InterruptedException {
        if (client != null) {
            client.destroy(false);
        }
        if (management != null) {
            management.destroy();
        }
        if (bootstrap != null) {
            bootstrap.destroy();
        }
    }

    @Test
    void enrollsRenewsAndReusesCredentialsAfterRestart() throws Exception {
        client = createClient();
        client.start();
        await(() -> registration() != null, 10);
        Registration first = registration();
        assertNotNull(first);
        assertEquals(1, authority.initialRequests.get());
        assertTrue(authority.unavailable.await(12, TimeUnit.SECONDS));
        assertEquals(first.getId(), registration().getId());

        await(() -> registration() != null && !first.getId().equals(registration().getId()), 40);
        assertArrayEquals(authority.failedCsr, authority.renewedCsr);
        assertEquals(3, authority.operationalRequests.get());

        String renewedId = registration().getId();
        client.destroy(false);
        client = createClient();
        client.start();
        await(() -> registration() != null && !renewedId.equals(registration().getId()), 10);
        assertEquals(1, authority.initialRequests.get());
        assertEquals(3, authority.operationalRequests.get());
    }

    @Test
    void rejectsUnlistedIdentityOtherEndpointAndInvalidSignatureAndPskOnEst() throws Exception {
        byte[] csr = EstCertificates.createCsr(ENDPOINT, keyPair());
        assertEquals(ResponseCode.FORBIDDEN,
                post("other", new byte[] { 1, 2, 3, 4, 5, 6, 7, 8, 1, 2, 3, 4, 5, 6, 7, 8 }, "/bootstrap/x509", csr)
                        .getCode());
        assertEquals(ResponseCode.BAD_REQUEST, post(GOOD_PSK_ID, GOOD_PSK_KEY, "/bootstrap/x509",
                EstCertificates.createCsr("another-endpoint", keyPair())).getCode());
        csr[csr.length - 1] ^= 1;
        assertEquals(ResponseCode.BAD_REQUEST, post(GOOD_PSK_ID, GOOD_PSK_KEY, "/bootstrap/x509", csr).getCode());
        assertEquals(ResponseCode.UNAUTHORIZED, post(GOOD_PSK_ID, GOOD_PSK_KEY, "/.well-known/est/sen", csr).getCode());
        assertEquals(0, authority.initialRequests.get());
        assertEquals(0, authority.operationalRequests.get());
    }

    @Test
    void rejectsCertificatesFromTheWrongIssuerOrForTheWrongKey() throws Exception {
        byte[] csr = EstCertificates.createCsr(ENDPOINT, keyPair());
        authority.invalidInitial = InvalidCertificate.WRONG_ISSUER;
        assertEquals(ResponseCode.BAD_GATEWAY, post(GOOD_PSK_ID, GOOD_PSK_KEY, "/bootstrap/x509", csr).getCode());
        authority.invalidInitial = InvalidCertificate.WRONG_KEY;
        assertEquals(ResponseCode.BAD_GATEWAY, post(GOOD_PSK_ID, GOOD_PSK_KEY, "/bootstrap/x509", csr).getCode());
        assertEquals(2, authority.initialRequests.get());
    }

    private LeshanTestClient createClient() {
        CaliforniumClientEndpointsProvider endpoints = new CaliforniumClientEndpointsProvider.Builder(
                new CoapsClientProtocolProvider()).setConfiguration(clientConfiguration).build();
        return LeshanTestClientBuilder.givenClient().with(endpoints).connectingTo(bootstrap).using(Protocol.COAPS)
                .named(ENDPOINT).usingPsk(GOOD_PSK_ID, GOOD_PSK_KEY)
                .usingEst(new CaliforniumEstEnrollment(store, clientConfiguration, new X509Certificate[] { serverCert },
                        authority.initial, authority.operational))
                .build();
    }

    private Registration registration() {
        return management.getRegistrationService().getByEndpoint(ENDPOINT);
    }

    private Response post(String identity, byte[] psk, String path, byte[] csr) throws Exception {
        DtlsConnectorConfig.Builder dtls = new DtlsConnectorConfig.Builder(clientConfiguration);
        dtls.setAddress(new InetSocketAddress(LOOPBACK, 0)).set(DtlsConfig.DTLS_ROLE, DtlsRole.CLIENT_ONLY);
        dtls.setPskStore(new SinglePskStore(identity, psk));
        CoapEndpoint endpoint = new CoapEndpoint.Builder().setConfiguration(clientConfiguration)
                .setConnector(new DTLSConnector(dtls.build())).build();
        try {
            endpoint.start();
            Request request = Request.newPost();
            request.setURI(bootstrap.getEndpoint(Protocol.COAPS).getURI().toString() + path);
            request.getOptions().setContentFormat(EstProtocol.PKCS10).setAccept(EstProtocol.CERTS_ONLY);
            Response response = request.setPayload(csr).send(endpoint).waitForResponse(5000);
            assertNotNull(response);
            return response;
        } finally {
            endpoint.destroy();
        }
    }

    private static void await(BooleanSupplier condition, int seconds) throws InterruptedException {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
        while (!condition.getAsBoolean() && System.nanoTime() < end) {
            Thread.sleep(50);
        }
        assertTrue(condition.getAsBoolean(), "Timed out waiting for EST registration");
    }

    private static KeyPair keyPair() throws Exception {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
        generator.initialize(new ECGenParameterSpec("secp256r1"));
        return generator.generateKeyPair();
    }

    private static X509Certificate certificate(X500Name issuer, KeyPair signer, X500Name subject, PublicKey key,
            boolean ca, boolean server, Instant start, Instant end) throws Exception {
        JcaX509v3CertificateBuilder cert = new JcaX509v3CertificateBuilder(issuer,
                BigInteger.valueOf(SERIAL.incrementAndGet()), Date.from(start), Date.from(end), subject, key);
        cert.addExtension(Extension.basicConstraints, true, new BasicConstraints(ca));
        cert.addExtension(Extension.keyUsage, true,
                new KeyUsage(ca ? KeyUsage.keyCertSign | KeyUsage.cRLSign : KeyUsage.digitalSignature));
        if (!ca) {
            cert.addExtension(Extension.extendedKeyUsage, false,
                    new ExtendedKeyUsage(server ? KeyPurposeId.id_kp_serverAuth : KeyPurposeId.id_kp_clientAuth));
        }
        if (server) {
            cert.addExtension(Extension.subjectAlternativeName, false,
                    new GeneralNames(new GeneralName(GeneralName.iPAddress, LOOPBACK.getHostAddress())));
        }
        return new JcaX509CertificateConverter()
                .getCertificate(cert.build(new JcaContentSignerBuilder("SHA256withECDSA").build(signer.getPrivate())));
    }

    private enum InvalidCertificate {
        WRONG_ISSUER, WRONG_KEY
    }

    private static final class TestCa implements CertificateAuthority {
        private final CountDownLatch unavailable = new CountDownLatch(1);
        private final AtomicInteger initialRequests = new AtomicInteger();
        private final AtomicInteger operationalRequests = new AtomicInteger();
        private final X500Name initialName = new X500Name("CN=Test Initial Device CA");
        private final X500Name operationalName = new X500Name("CN=Test Operational Device CA");
        private final KeyPair initialKey;
        private final KeyPair operationalKey;
        private final X509Certificate initial;
        private final X509Certificate operational;
        private volatile InvalidCertificate invalidInitial;
        private volatile byte[] failedCsr;
        private volatile byte[] renewedCsr;

        TestCa() throws Exception {
            initialKey = keyPair();
            operationalKey = keyPair();
            Instant now = Instant.now();
            initial = certificate(initialName, initialKey, initialName, initialKey.getPublic(), true, false,
                    now.minusSeconds(600), now.plusSeconds(86400));
            operational = certificate(operationalName, operationalKey, operationalName, operationalKey.getPublic(),
                    true, false, now.minusSeconds(600), now.plusSeconds(86400));
        }

        @Override
        public List<X509Certificate> sign(Profile profile, byte[] csr) throws CertificateAuthorityException {
            try {
                PublicKey key = EstCertificates.verifyCsr(csr, ENDPOINT);
                Instant now = Instant.now();
                X500Name subject = new X500Name("CN=" + ENDPOINT);
                if (profile == Profile.INITIAL) {
                    initialRequests.incrementAndGet();
                    if (invalidInitial == InvalidCertificate.WRONG_ISSUER) {
                        return Arrays.asList(certificate(operationalName, operationalKey, subject, key, false, false,
                                now.minusSeconds(10), now.plusSeconds(3600)), operational);
                    }
                    PublicKey issuedKey = invalidInitial == InvalidCertificate.WRONG_KEY ? keyPair().getPublic() : key;
                    return Arrays.asList(certificate(initialName, initialKey, subject, issuedKey, false, false,
                            now.minusSeconds(10), now.plusSeconds(3600)), initial);
                }
                int attempt = operationalRequests.incrementAndGet();
                if (attempt == 2) {
                    failedCsr = csr.clone();
                    unavailable.countDown();
                    throw new CertificateAuthorityException(CertificateAuthorityException.Reason.UNAVAILABLE,
                            "CA temporarily unavailable");
                }
                Instant start = now.minusSeconds(attempt == 1 ? 190 : 10);
                Instant expiry = now.plusSeconds(attempt == 1 ? 55 : 7200);
                if (attempt == 3) {
                    renewedCsr = csr.clone();
                }
                return Arrays.asList(
                        certificate(operationalName, operationalKey, subject, key, false, false, start, expiry),
                        operational);
            } catch (CertificateAuthorityException e) {
                throw e;
            } catch (Exception e) {
                throw new CertificateAuthorityException(CertificateAuthorityException.Reason.INVALID_RESPONSE,
                        "Test CA failed", e);
            }
        }

        @Override
        public List<X509Certificate> getCaCertificates(Profile profile) {
            return Collections.singletonList(profile == Profile.INITIAL ? initial : operational);
        }
    }
}
