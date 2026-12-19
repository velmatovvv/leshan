/*******************************************************************************
 * Copyright (c) 2026 the Leshan contributors.
 *
 * This program and the accompanying materials are made available under the
 * terms of the Eclipse Public License v2.0 and Eclipse Distribution License v1.0
 * which accompany this distribution.
 *******************************************************************************/
package org.eclipse.leshan.client.est;

import org.eclipse.leshan.client.servers.ServerInfo;

/** Acquires and persists credentials for an EST-provisioned device management account. */
public interface EstEnrollment {
    EstCredentials acquire(String endpoint, ServerInfo bootstrap, ServerInfo management)
            throws EstEnrollmentException, InterruptedException;

    EstCredentials renew(String endpoint, ServerInfo bootstrap, ServerInfo management, EstCredentials current)
            throws EstEnrollmentException, InterruptedException;
}
