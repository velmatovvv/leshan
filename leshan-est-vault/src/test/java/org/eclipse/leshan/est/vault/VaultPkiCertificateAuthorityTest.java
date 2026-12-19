/*******************************************************************************
 * Copyright (c) 2026 the Leshan contributors.
 *
 * This program and the accompanying materials are made available under the
 * terms of the Eclipse Public License v2.0 and Eclipse Distribution License v1.0
 * which accompany this distribution.
 *******************************************************************************/
package org.eclipse.leshan.est.vault;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.InputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.security.spec.ECGenParameterSpec;
import java.util.List;

import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

import org.bouncycastle.asn1.x500.X500Name;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;
import org.bouncycastle.pkcs.jcajce.JcaPKCS10CertificationRequestBuilder;
import org.eclipse.leshan.bsserver.est.CertificateAuthority.Profile;
import org.eclipse.leshan.bsserver.est.CertificateAuthorityException;
import org.eclipse.leshan.est.vault.VaultPkiCertificateAuthority.Role;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;

@EnabledIfEnvironmentVariable(named = "LESHAN_TEST_VAULT_ADDRESS", matches = "https://.+")
class VaultPkiCertificateAuthorityTest {
    @TempDir
    Path temporary;

    @Test
    void signsBothProfilesAndRereadsVaultAgentToken() throws Exception {
        Path agentSink = Paths.get(System.getenv("LESHAN_TEST_VAULT_TOKEN_FILE"));
        Path tokenFile = temporary.resolve("token");
        Files.copy(agentSink, tokenFile);
        VaultPkiCertificateAuthority vault = new VaultPkiCertificateAuthority(
                URI.create(System.getenv("LESHAN_TEST_VAULT_ADDRESS")), "pki", tokenFile, tls(),
                new Role("initial-device", "initial-issuer"), new Role("operational-device", "operational-issuer"));

        KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
        generator.initialize(new ECGenParameterSpec("secp256r1"));
        KeyPair key = generator.generateKeyPair();
        byte[] csr = new JcaPKCS10CertificationRequestBuilder(new X500Name("CN=est-device"), key.getPublic())
                .build(new JcaContentSignerBuilder("SHA256withECDSA").build(key.getPrivate())).getEncoded();

        List<X509Certificate> initial = vault.sign(Profile.INITIAL, csr);
        initial.get(0).verify(vault.getCaCertificates(Profile.INITIAL).get(0).getPublicKey());
        assertEquals(key.getPublic(), initial.get(0).getPublicKey());
        assertTrue(initial.get(0).getExtendedKeyUsage().contains("1.3.6.1.5.5.7.3.2"));

        Files.write(tokenFile, "invalid-test-token".getBytes(StandardCharsets.US_ASCII));
        CertificateAuthorityException rejected = assertThrows(CertificateAuthorityException.class,
                () -> vault.sign(Profile.OPERATIONAL, csr));
        assertEquals(CertificateAuthorityException.Reason.UNAVAILABLE, rejected.getReason());
        Files.write(tokenFile, Files.readAllBytes(agentSink));

        List<X509Certificate> operational = vault.sign(Profile.OPERATIONAL, csr);
        operational.get(0).verify(vault.getCaCertificates(Profile.OPERATIONAL).get(0).getPublicKey());
        assertEquals(key.getPublic(), operational.get(0).getPublicKey());
        assertTrue(operational.get(0).getExtendedKeyUsage().contains("1.3.6.1.5.5.7.3.2"));
    }

    private SSLContext tls() throws Exception {
        KeyStore trust = KeyStore.getInstance(KeyStore.getDefaultType());
        trust.load(null, null);
        try (InputStream input = Files.newInputStream(Paths.get(System.getenv("LESHAN_TEST_VAULT_TLS_CA")))) {
            Certificate certificate = CertificateFactory.getInstance("X.509").generateCertificate(input);
            trust.setCertificateEntry("vault", certificate);
        }
        TrustManagerFactory factory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        factory.init(trust);
        SSLContext context = SSLContext.getInstance("TLS");
        context.init(null, factory.getTrustManagers(), null);
        return context;
    }
}
