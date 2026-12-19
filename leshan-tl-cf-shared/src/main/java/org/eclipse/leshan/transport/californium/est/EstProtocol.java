/*******************************************************************************
 * Copyright (c) 2026 the Leshan contributors.
 *
 * This program and the accompanying materials are made available under the
 * terms of the Eclipse Public License v2.0 and Eclipse Distribution License v1.0
 * which accompany this distribution.
 *******************************************************************************/
package org.eclipse.leshan.transport.californium.est;

public final class EstProtocol {
    public static final String WELL_KNOWN = ".well-known";
    public static final String EST = "est";
    public static final String CA_CERTS = "crts";
    public static final String ENROLL = "sen";
    public static final String REENROLL = "sren";
    public static final String BOOTSTRAP = "bootstrap";
    public static final String INITIAL_CERTIFICATE = "x509";
    public static final int CERTS_ONLY = 281;
    public static final int PKCS10 = 286;
    public static final int MAX_CSR_LENGTH = 4096;

    private EstProtocol() {
    }
}
