/*******************************************************************************
 * Copyright (c) 2026 the Leshan contributors.
 *
 * This program and the accompanying materials are made available under the
 * terms of the Eclipse Public License v2.0 and Eclipse Distribution License v1.0
 * which accompany this distribution.
 *******************************************************************************/
package org.eclipse.leshan.demo.client.est;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.util.Properties;

import org.eclipse.californium.elements.config.Configuration;
import org.eclipse.leshan.client.est.EstEnrollment;
import org.eclipse.leshan.transport.californium.client.est.CaliforniumEstEnrollment;

public final class EstDemoConfiguration {
    private EstDemoConfiguration() {
    }

    public static EstEnrollment load(Path file, Configuration configuration) throws Exception {
        Properties settings = new Properties();
        try (InputStream input = Files.newInputStream(file)) {
            settings.load(input);
        }
        Path base = file.toAbsolutePath().getParent();
        Path credentials = base.resolve(required(settings, "credentials"));
        String passwordVariable = required(settings, "password-env");
        String password = System.getenv(passwordVariable);
        if (password == null || password.isEmpty()) {
            throw new IllegalArgumentException("Set the EST credential password in " + passwordVariable);
        }

        X509Certificate[] bootstrapTrust;
        CertificateFactory factory = CertificateFactory.getInstance("X.509");
        try (InputStream input = Files.newInputStream(base.resolve(required(settings, "bootstrap.ca")))) {
            bootstrapTrust = factory.generateCertificates(input).toArray(new X509Certificate[0]);
        }
        return new CaliforniumEstEnrollment(new Pkcs12EstCredentialStore(credentials, password.toCharArray()),
                configuration, bootstrapTrust, certificate(factory, base.resolve(required(settings, "initial.ca"))),
                certificate(factory, base.resolve(required(settings, "operational.ca"))));
    }

    private static String required(Properties settings, String key) {
        String value = settings.getProperty(key, "").trim();
        if (value.isEmpty()) {
            throw new IllegalArgumentException("Missing EST property " + key);
        }
        return value;
    }

    private static X509Certificate certificate(CertificateFactory factory, Path file) throws Exception {
        try (InputStream input = Files.newInputStream(file)) {
            return (X509Certificate) factory.generateCertificate(input);
        }
    }
}
