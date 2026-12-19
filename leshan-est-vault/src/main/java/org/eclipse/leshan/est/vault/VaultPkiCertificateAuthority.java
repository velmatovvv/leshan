/*******************************************************************************
 * Copyright (c) 2026 the Leshan contributors.
 *
 * This program and the accompanying materials are made available under the
 * terms of the Eclipse Public License v2.0 and Eclipse Distribution License v1.0
 * which accompany this distribution.
 *******************************************************************************/
package org.eclipse.leshan.est.vault;

import static org.eclipse.leshan.bsserver.est.CertificateAuthorityException.Reason.INVALID_RESPONSE;
import static org.eclipse.leshan.bsserver.est.CertificateAuthorityException.Reason.REJECTED;
import static org.eclipse.leshan.bsserver.est.CertificateAuthorityException.Reason.UNAVAILABLE;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLHandshakeException;

import org.eclipse.leshan.bsserver.est.CertificateAuthority;
import org.eclipse.leshan.bsserver.est.CertificateAuthorityException;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/** Signs device CSRs with configured Vault PKI roles using a Vault Agent token sink. */
public final class VaultPkiCertificateAuthority implements CertificateAuthority {
    private static final int TIMEOUT_MILLIS = 5000;
    private static final int MAX_RESPONSE_BYTES = 128 * 1024;

    private final String baseUrl;
    private final String mount;
    private final Path tokenFile;
    private final SSLContext tls;
    private final Role initial;
    private final Role operational;
    private final ObjectMapper json = new ObjectMapper();

    public VaultPkiCertificateAuthority(URI address, String mount, Path tokenFile, SSLContext tls, Role initial,
            Role operational) {
        if (!"https".equals(address.getScheme()) || address.getHost() == null || address.getUserInfo() != null
                || address.getQuery() != null || address.getFragment() != null
                || !(address.getPath().isEmpty() || "/".equals(address.getPath()))) {
            throw new IllegalArgumentException("Expected a Vault HTTPS origin");
        }
        this.baseUrl = address.toString().replaceFirst("/$", "") + "/v1/";
        for (String part : mount.split("/", -1)) {
            validateSegment(part);
        }
        this.mount = mount;
        this.tokenFile = Objects.requireNonNull(tokenFile);
        this.tls = Objects.requireNonNull(tls);
        this.initial = Objects.requireNonNull(initial);
        this.operational = Objects.requireNonNull(operational);
        if (initial.name.equals(operational.name) || initial.issuer.equals(operational.issuer)) {
            throw new IllegalArgumentException("EST requires distinct Vault roles and issuers");
        }
    }

    public static final class Role {
        private final String name;
        private final String issuer;

        public Role(String name, String issuer) {
            validateSegment(name);
            validateSegment(issuer);
            this.name = name;
            this.issuer = issuer;
        }
    }

    @Override
    public List<X509Certificate> sign(Profile profile, byte[] csr) throws CertificateAuthorityException {
        String pem = "-----BEGIN CERTIFICATE REQUEST-----\n"
                + Base64.getMimeEncoder(64, new byte[] { '\n' }).encodeToString(csr)
                + "\n-----END CERTIFICATE REQUEST-----\n";
        Role role = profile == Profile.INITIAL ? initial : operational;
        JsonNode data = request("POST", "sign/" + role.name,
                json.createObjectNode().put("csr", pem).put("format", "pem").put("exclude_cn_from_sans", true));
        return certificates(data, true);
    }

    @Override
    public List<X509Certificate> getCaCertificates(Profile profile) throws CertificateAuthorityException {
        Role role = profile == Profile.INITIAL ? initial : operational;
        return certificates(request("GET", "issuer/" + role.issuer + "/json", null), false);
    }

    private List<X509Certificate> certificates(JsonNode data, boolean signed) throws CertificateAuthorityException {
        try {
            CertificateFactory factory = CertificateFactory.getInstance("X.509");
            Set<X509Certificate> result = new LinkedHashSet<>();
            result.add(readCertificate(factory, data.path("certificate")));
            if (signed && !data.path("issuing_ca").isMissingNode()) {
                result.add(readCertificate(factory, data.path("issuing_ca")));
            }
            JsonNode chain = data.path("ca_chain");
            if (chain.isArray()) {
                for (JsonNode certificate : chain) {
                    result.add(readCertificate(factory, certificate));
                }
            }
            return new ArrayList<>(result);
        } catch (CertificateException e) {
            throw new CertificateAuthorityException(INVALID_RESPONSE, "Vault returned invalid certificates", e);
        }
    }

    private static X509Certificate readCertificate(CertificateFactory factory, JsonNode pem)
            throws CertificateException {
        if (!pem.isTextual()) {
            throw new CertificateException("Missing Vault certificate");
        }
        return (X509Certificate) factory
                .generateCertificate(new ByteArrayInputStream(pem.textValue().getBytes(StandardCharsets.US_ASCII)));
    }

    private JsonNode request(String method, String path, JsonNode body) throws CertificateAuthorityException {
        HttpsURLConnection connection = null;
        try {
            String token;
            try (InputStream input = Files.newInputStream(tokenFile)) {
                token = new String(readBounded(input, 4096), StandardCharsets.US_ASCII).trim();
            }
            if (token.isEmpty() || token.chars().anyMatch(c -> c <= 32 || c >= 127)) {
                throw new CertificateAuthorityException(UNAVAILABLE, "Missing or invalid Vault Agent token");
            }
            connection = (HttpsURLConnection) URI.create(baseUrl + mount + "/" + path).toURL().openConnection();
            connection.setSSLSocketFactory(tls.getSocketFactory());
            connection.setInstanceFollowRedirects(false);
            connection.setConnectTimeout(TIMEOUT_MILLIS);
            connection.setReadTimeout(TIMEOUT_MILLIS);
            connection.setRequestMethod(method);
            connection.setRequestProperty("Accept", "application/json");
            connection.setRequestProperty("X-Vault-Token", token);
            if (body != null) {
                byte[] payload = json.writeValueAsBytes(body);
                connection.setDoOutput(true);
                connection.setRequestProperty("Content-Type", "application/json");
                connection.setFixedLengthStreamingMode(payload.length);
                try (OutputStream output = connection.getOutputStream()) {
                    output.write(payload);
                }
            }

            int status = connection.getResponseCode();
            if (status == 429 || status == 502 || status == 503 || status == 504 || status == 500) {
                throw new CertificateAuthorityException(UNAVAILABLE, "Vault temporarily unavailable");
            }
            if (status == 401 || status == 403) {
                throw new CertificateAuthorityException(UNAVAILABLE, "Vault Agent token rejected by Vault");
            }
            if (status == 400 && body != null) {
                throw new CertificateAuthorityException(REJECTED, "Vault PKI role rejected the CSR");
            }
            if (status != 200) {
                throw new CertificateAuthorityException(INVALID_RESPONSE, "Unexpected Vault HTTP status " + status);
            }
            try (InputStream input = connection.getInputStream()) {
                JsonNode root = json.readTree(readBounded(input, MAX_RESPONSE_BYTES));
                if (root == null || !root.path("data").isObject()) {
                    throw new CertificateAuthorityException(INVALID_RESPONSE, "Invalid Vault response data");
                }
                return root.path("data");
            } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
                throw new CertificateAuthorityException(INVALID_RESPONSE, "Invalid Vault response JSON", e);
            }
        } catch (SSLHandshakeException e) {
            throw new CertificateAuthorityException(INVALID_RESPONSE, "Vault TLS verification failed", e);
        } catch (IOException e) {
            throw new CertificateAuthorityException(UNAVAILABLE, "Vault request failed", e);
        } finally {
            if (connection != null) {
                connection.disconnect();
            }
        }
    }

    private static byte[] readBounded(InputStream input, int limit) throws IOException {
        byte[] buffer = new byte[4096];
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        int count;
        while ((count = input.read(buffer)) != -1) {
            if (limit - output.size() < count) {
                throw new IOException("Vault input exceeds size limit");
            }
            output.write(buffer, 0, count);
        }
        return output.toByteArray();
    }

    private static void validateSegment(String segment) {
        if (!segment.matches("[a-zA-Z0-9_.-]+") || ".".equals(segment) || "..".equals(segment)) {
            throw new IllegalArgumentException("Invalid Vault path segment");
        }
    }
}
