/*******************************************************************************
 * Copyright (c) 2026 the Leshan contributors.
 *
 * This program and the accompanying materials are made available under the
 * terms of the Eclipse Public License v2.0 and Eclipse Distribution License v1.0
 * which accompany this distribution.
 *******************************************************************************/
package org.eclipse.leshan.bsserver.est;

public class CertificateAuthorityException extends Exception {
    private static final long serialVersionUID = 1L;

    public enum Reason {
        REJECTED, UNAVAILABLE, INVALID_RESPONSE
    }

    private final Reason reason;

    public CertificateAuthorityException(Reason reason, String message) {
        this(reason, message, null);
    }

    public CertificateAuthorityException(Reason reason, String message, Throwable cause) {
        super(message, cause);
        this.reason = reason;
    }

    public Reason getReason() {
        return reason;
    }
}
