/*******************************************************************************
 * Copyright (c) 2026 the Leshan contributors.
 *
 * This program and the accompanying materials are made available under the
 * terms of the Eclipse Public License v2.0 and Eclipse Distribution License v1.0
 * which accompany this distribution.
 *******************************************************************************/
package org.eclipse.leshan.demo.bsserver.est;

import java.io.InputStream;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.util.Arrays;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;

import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

import org.eclipse.leshan.est.vault.VaultPkiCertificateAuthority;
import org.eclipse.leshan.est.vault.VaultPkiCertificateAuthority.Role;
import org.eclipse.leshan.transport.californium.bsserver.est.EstResources;

public final class EstDemoConfiguration {
    private EstDemoConfiguration() {
    }

    public static EstResources load(Path file) throws Exception {
        Properties settings = new Properties();
        try (InputStream input = Files.newInputStream(file)) {
            settings.load(input);
        }
        Path base = file.toAbsolutePath().getParent();
        SSLContext tls = SSLContext.getInstance("TLS");
        if (settings.containsKey("vault.tls-ca")) {
            TrustManagerFactory trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            KeyStore ca = KeyStore.getInstance(KeyStore.getDefaultType());
            ca.load(null, null);
            try (InputStream input = Files.newInputStream(base.resolve(required(settings, "vault.tls-ca")))) {
                int i = 0;
                for (Certificate certificate : CertificateFactory.getInstance("X.509").generateCertificates(input)) {
                    ca.setCertificateEntry("vault-ca-" + i++, certificate);
                }
            }
            trust.init(ca);
            tls.init(null, trust.getTrustManagers(), null);
        } else {
            tls.init(null, null, null);
        }
        VaultPkiCertificateAuthority vault = new VaultPkiCertificateAuthority(
                URI.create(required(settings, "vault.address")), required(settings, "vault.mount"),
                base.resolve(required(settings, "vault.token-file")), tls,
                new Role(required(settings, "initial.role"), required(settings, "initial.issuer")),
                new Role(required(settings, "operational.role"), required(settings, "operational.issuer")));
        Set<String> endpoints = Arrays.stream(required(settings, "endpoints").split(",")).map(String::trim)
                .filter(name -> !name.isEmpty()).collect(Collectors.toSet());
        if (endpoints.isEmpty()) {
            throw new IllegalArgumentException("EST requires at least one enabled endpoint");
        }
        return new EstResources(vault, certificate(base.resolve(required(settings, "initial.ca"))),
                certificate(base.resolve(required(settings, "operational.ca"))), endpoints);
    }

    private static String required(Properties settings, String key) {
        String value = settings.getProperty(key, "").trim();
        if (value.isEmpty()) {
            throw new IllegalArgumentException("Missing EST property " + key);
        }
        return value;
    }

    private static X509Certificate certificate(Path file) throws Exception {
        try (InputStream input = Files.newInputStream(file)) {
            return (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(input);
        }
    }
}
