/*******************************************************************************
 * Copyright (c) 2026 the Leshan contributors.
 *
 * This program and the accompanying materials are made available under the
 * terms of the Eclipse Public License v2.0 and Eclipse Distribution License v1.0
 * which accompany this distribution.
 *******************************************************************************/
package org.eclipse.leshan.demo.client.est;

import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.KeyStore.PrivateKeyEntry;
import java.security.cert.X509Certificate;
import java.util.Arrays;

import org.eclipse.leshan.client.est.EstCredentialStore;
import org.eclipse.leshan.client.est.EstCredentials;

public final class Pkcs12EstCredentialStore implements EstCredentialStore {
    private final Path file;
    private final char[] password;

    public Pkcs12EstCredentialStore(Path file, char[] password) {
        this.file = file.toAbsolutePath();
        this.password = password.clone();
    }

    @Override
    public synchronized EstCredentials load(String alias) throws IOException, GeneralSecurityException {
        KeyStore store = open();
        PrivateKeyEntry entry = (PrivateKeyEntry) store.getEntry(alias, new KeyStore.PasswordProtection(password));
        if (entry == null) {
            return null;
        }
        X509Certificate[] chain = Arrays.copyOf(entry.getCertificateChain(), entry.getCertificateChain().length,
                X509Certificate[].class);
        return new EstCredentials(entry.getPrivateKey(), chain);
    }

    @Override
    public synchronized void save(String alias, EstCredentials credentials)
            throws IOException, GeneralSecurityException {
        KeyStore store = open();
        store.setKeyEntry(alias, credentials.getKey(), password, credentials.getChain());
        Path temporary = Files.createTempFile(file.getParent(), ".leshan-est-", ".p12");
        try {
            try (FileOutputStream output = new FileOutputStream(temporary.toFile())) {
                store.store(output, password);
                output.getFD().sync();
            }
            Files.move(temporary, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(temporary);
        }
    }

    private KeyStore open() throws IOException, GeneralSecurityException {
        KeyStore store = KeyStore.getInstance("PKCS12");
        try (InputStream input = Files.newInputStream(file)) {
            store.load(input, password);
        } catch (NoSuchFileException e) {
            store.load(null, password);
        }
        return store;
    }
}
