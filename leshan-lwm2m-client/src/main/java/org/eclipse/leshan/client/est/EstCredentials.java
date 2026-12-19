/*******************************************************************************
 * Copyright (c) 2026 the Leshan contributors.
 *
 * This program and the accompanying materials are made available under the
 * terms of the Eclipse Public License v2.0 and Eclipse Distribution License v1.0
 * which accompany this distribution.
 *******************************************************************************/
package org.eclipse.leshan.client.est;

import java.security.PrivateKey;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

public final class EstCredentials {
    private final PrivateKey key;
    private final X509Certificate[] chain;

    public EstCredentials(PrivateKey key, X509Certificate[] chain) {
        this.key = Objects.requireNonNull(key);
        if (chain.length == 0) {
            throw new IllegalArgumentException("Expected a client certificate");
        }
        this.chain = chain.clone();
    }

    public PrivateKey getKey() {
        return key;
    }

    public X509Certificate[] getChain() {
        return chain.clone();
    }

    public X509Certificate getCertificate() {
        return chain[0];
    }

    public Instant renewalTime() {
        Instant expiry = getCertificate().getNotAfter().toInstant();
        Duration lead = Duration.between(getCertificate().getNotBefore().toInstant(), expiry).dividedBy(5);
        Duration week = Duration.ofDays(7);
        return expiry.minus(lead.compareTo(week) > 0 ? week : lead);
    }
}
