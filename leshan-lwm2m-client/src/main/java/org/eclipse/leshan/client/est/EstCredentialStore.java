/*******************************************************************************
 * Copyright (c) 2026 the Leshan contributors.
 *
 * This program and the accompanying materials are made available under the
 * terms of the Eclipse Public License v2.0 and Eclipse Distribution License v1.0
 * which accompany this distribution.
 *******************************************************************************/
package org.eclipse.leshan.client.est;

import java.io.IOException;
import java.security.GeneralSecurityException;

public interface EstCredentialStore {
    /** Returns the credentials stored under the alias, or null if absent. */
    EstCredentials load(String alias) throws IOException, GeneralSecurityException;

    /** Atomically creates or replaces the credentials under the alias. */
    void save(String alias, EstCredentials credentials) throws IOException, GeneralSecurityException;
}
