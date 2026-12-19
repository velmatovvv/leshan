/*******************************************************************************
 * Copyright (c) 2026 the Leshan contributors.
 *
 * This program and the accompanying materials are made available under the
 * terms of the Eclipse Public License v2.0 and Eclipse Distribution License v1.0
 * which accompany this distribution.
 *******************************************************************************/
package org.eclipse.leshan.bsserver.est;

import java.security.cert.X509Certificate;
import java.util.List;

public interface CertificateAuthority {
    enum Profile {
        INITIAL, OPERATIONAL
    }

    /**
     * Sign a verified DER PKCS#10 request. Return the leaf followed by its issuing chain.
     */
    List<X509Certificate> sign(Profile profile, byte[] csr) throws CertificateAuthorityException;

    /**
     * Return the issuing CA and its chain for distribution to devices.
     */
    List<X509Certificate> getCaCertificates(Profile profile) throws CertificateAuthorityException;
}
