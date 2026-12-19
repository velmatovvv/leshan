/*******************************************************************************
 * Copyright (c) 2026 the Leshan contributors.
 *
 * This program and the accompanying materials are made available under the
 * terms of the Eclipse Public License v2.0 and Eclipse Distribution License v1.0
 * which accompany this distribution.
 *******************************************************************************/
package org.eclipse.leshan.demo.client.est;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.cert.X509Certificate;
import java.security.spec.ECGenParameterSpec;
import java.time.Instant;
import java.util.Date;

import org.bouncycastle.asn1.x500.X500Name;
import org.bouncycastle.cert.jcajce.JcaX509CertificateConverter;
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;
import org.eclipse.leshan.client.est.EstCredentials;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class Pkcs12EstCredentialStoreTest {
    @TempDir
    Path temporary;

    @Test
    void persistsAndReplacesTheKeyPair() throws Exception {
        Path file = temporary.resolve("device.p12");
        char[] password = "test-store-password".toCharArray();
        Pkcs12EstCredentialStore store = new Pkcs12EstCredentialStore(file, password);
        assertNull(store.load("device"));
        EstCredentials initial = credentials(1);
        store.save("device", initial);
        EstCredentials loaded = new Pkcs12EstCredentialStore(file, password).load("device");
        assertEquals(initial.getCertificate(), loaded.getCertificate());
        assertArrayEquals(initial.getKey().getEncoded(), loaded.getKey().getEncoded());

        EstCredentials renewed = credentials(2);
        store.save("device", renewed);
        loaded = new Pkcs12EstCredentialStore(file, password).load("device");
        assertEquals(renewed.getCertificate(), loaded.getCertificate());
        assertArrayEquals(renewed.getKey().getEncoded(), loaded.getKey().getEncoded());
        assertThrows(IOException.class,
                () -> new Pkcs12EstCredentialStore(file, "wrong-password".toCharArray()).load("device"));
    }

    private static EstCredentials credentials(int serial) throws Exception {
        KeyPairGenerator generator = KeyPairGenerator.getInstance("EC");
        generator.initialize(new ECGenParameterSpec("secp256r1"));
        KeyPair key = generator.generateKeyPair();
        X500Name subject = new X500Name("CN=est-device");
        Instant now = Instant.now();
        X509Certificate certificate = new JcaX509CertificateConverter()
                .getCertificate(new JcaX509v3CertificateBuilder(subject, BigInteger.valueOf(serial), Date.from(now),
                        Date.from(now.plusSeconds(600)), subject, key.getPublic())
                                .build(new JcaContentSignerBuilder("SHA256withECDSA").build(key.getPrivate())));
        return new EstCredentials(key.getPrivate(), new X509Certificate[] { certificate });
    }
}
