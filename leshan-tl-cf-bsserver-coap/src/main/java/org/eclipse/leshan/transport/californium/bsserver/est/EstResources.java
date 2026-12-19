/*******************************************************************************
 * Copyright (c) 2026 the Leshan contributors.
 *
 * This program and the accompanying materials are made available under the
 * terms of the Eclipse Public License v2.0 and Eclipse Distribution License v1.0
 * which accompany this distribution.
 *******************************************************************************/
package org.eclipse.leshan.transport.californium.bsserver.est;

import static org.eclipse.californium.core.coap.CoAP.ResponseCode.BAD_GATEWAY;
import static org.eclipse.californium.core.coap.CoAP.ResponseCode.BAD_REQUEST;
import static org.eclipse.californium.core.coap.CoAP.ResponseCode.CHANGED;
import static org.eclipse.californium.core.coap.CoAP.ResponseCode.CONTENT;
import static org.eclipse.californium.core.coap.CoAP.ResponseCode.FORBIDDEN;
import static org.eclipse.californium.core.coap.CoAP.ResponseCode.NOT_ACCEPTABLE;
import static org.eclipse.californium.core.coap.CoAP.ResponseCode.NOT_FOUND;
import static org.eclipse.californium.core.coap.CoAP.ResponseCode.REQUEST_ENTITY_TOO_LARGE;
import static org.eclipse.californium.core.coap.CoAP.ResponseCode.SERVICE_UNAVAILABLE;
import static org.eclipse.californium.core.coap.CoAP.ResponseCode.UNAUTHORIZED;
import static org.eclipse.californium.core.coap.CoAP.ResponseCode.UNSUPPORTED_CONTENT_FORMAT;
import static org.eclipse.leshan.bsserver.est.CertificateAuthority.Profile.INITIAL;
import static org.eclipse.leshan.bsserver.est.CertificateAuthority.Profile.OPERATIONAL;

import java.io.IOException;
import java.security.GeneralSecurityException;
import java.security.Principal;
import java.security.PublicKey;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;

import org.eclipse.californium.core.CoapExchange;
import org.eclipse.californium.core.CoapResource;
import org.eclipse.californium.core.CoapServer;
import org.eclipse.californium.core.coap.CoAP;
import org.eclipse.californium.core.coap.OptionSet;
import org.eclipse.californium.core.coap.Response;
import org.eclipse.californium.core.server.resources.Resource;
import org.eclipse.californium.elements.auth.PreSharedKeyIdentity;
import org.eclipse.californium.elements.auth.X509CertPath;
import org.eclipse.leshan.bsserver.est.CertificateAuthority;
import org.eclipse.leshan.bsserver.est.CertificateAuthority.Profile;
import org.eclipse.leshan.bsserver.est.CertificateAuthorityException;
import org.eclipse.leshan.bsserver.security.BootstrapSecurityStore;
import org.eclipse.leshan.core.security.certificate.util.X509CertUtil;
import org.eclipse.leshan.servers.security.SecurityInfo;
import org.eclipse.leshan.transport.californium.est.EstCertificates;
import org.eclipse.leshan.transport.californium.est.EstProtocol;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Adds certificate provisioning resources to a Californium bootstrap server. */
public final class EstResources {
    private static final Logger LOG = LoggerFactory.getLogger(EstResources.class);
    private static final int RETRY_SECONDS = 30;

    private final CertificateAuthority authority;
    private final X509Certificate initialIssuer;
    private final X509Certificate operationalIssuer;
    private final Set<String> endpoints;

    public EstResources(CertificateAuthority authority, X509Certificate initialIssuer,
            X509Certificate operationalIssuer, Set<String> endpoints) {
        this.authority = Objects.requireNonNull(authority);
        this.initialIssuer = Objects.requireNonNull(initialIssuer);
        this.operationalIssuer = Objects.requireNonNull(operationalIssuer);
        if (initialIssuer.getPublicKey().equals(operationalIssuer.getPublicKey())
                || !X509CertUtil.canBeUsedToVerifySignature(initialIssuer)
                || !X509CertUtil.canBeUsedToVerifySignature(operationalIssuer)) {
            throw new IllegalArgumentException("EST requires distinct initial and operational issuing CA keys");
        }
        this.endpoints = Collections.unmodifiableSet(new HashSet<>(endpoints));
    }

    public void install(CoapServer server, BootstrapSecurityStore securityStore, ThreadPoolExecutor executor) {
        Objects.requireNonNull(securityStore, "EST requires a BootstrapSecurityStore");
        Resource wellKnown = server.getRoot().getChild(EstProtocol.WELL_KNOWN);
        if (wellKnown == null) {
            wellKnown = new CoapResource(EstProtocol.WELL_KNOWN, false);
            server.add(wellKnown);
        }
        Set<String> inProgress = ConcurrentHashMap.newKeySet();
        CoapResource est = new CoapResource(EstProtocol.EST);
        est.add(new Operation(EstProtocol.CA_CERTS, null, securityStore, executor, inProgress));
        est.add(new Operation(EstProtocol.ENROLL, OPERATIONAL, securityStore, executor, inProgress));
        est.add(new Operation(EstProtocol.REENROLL, OPERATIONAL, securityStore, executor, inProgress));
        wellKnown.add(est);
        CoapResource bootstrap = new CoapResource(EstProtocol.BOOTSTRAP, false);
        bootstrap.add(new Operation(EstProtocol.INITIAL_CERTIFICATE, INITIAL, securityStore, executor, inProgress));
        server.add(bootstrap);
    }

    private X509Certificate issuer(Profile profile) {
        return profile == INITIAL ? initialIssuer : operationalIssuer;
    }

    private String authenticate(Principal principal, Profile profile) throws GeneralSecurityException {
        if (!(principal instanceof X509CertPath)) {
            return null;
        }
        X509CertPath path = (X509CertPath) principal;
        X509Certificate leaf = path.getTarget();
        String endpoint = EstCertificates.endpointName(leaf);
        if (endpoints.contains(endpoint)) {
            List<X509Certificate> chain = X509CertUtil.toX509CertificatesList(path.getPath().getCertificates());
            EstCertificates.verifyClientChain(leaf, chain, Collections.singleton(issuer(profile)), endpoint,
                    leaf.getPublicKey());
            return endpoint;
        }
        return null;
    }

    private static Response unavailable() {
        Response response = new Response(SERVICE_UNAVAILABLE);
        response.getOptions().setMaxAge(RETRY_SECONDS);
        return response;
    }

    private final class Operation extends CoapResource {
        private final Profile profile;
        private final BootstrapSecurityStore securityStore;
        private final ThreadPoolExecutor executor;
        private final Set<String> inProgress;

        Operation(String name, Profile profile, BootstrapSecurityStore securityStore, ThreadPoolExecutor executor,
                Set<String> inProgress) {
            super(name, profile != INITIAL);
            this.profile = profile;
            this.securityStore = securityStore;
            this.executor = executor;
            this.inProgress = inProgress;
            if (profile != INITIAL) {
                getAttributes().addResourceType("ace.est." + name);
                getAttributes().addContentType(EstProtocol.CERTS_ONLY);
            }
        }

        @Override
        public void handleGET(CoapExchange exchange) {
            if (profile != null) {
                super.handleGET(exchange);
                return;
            }
            if (!checkTransportAndAccept(exchange)) {
                return;
            }
            Principal principal = exchange.advanced().getRequest().getSourceContext().getPeerIdentity();
            String endpoint = authenticateForExchange(exchange, principal);
            if (endpoint != null) {
                submit(exchange, endpoint, null, null);
            }
        }

        @Override
        public void handlePOST(CoapExchange exchange) {
            if (profile == null) {
                super.handlePOST(exchange);
                return;
            }
            if (!checkTransportAndAccept(exchange)) {
                return;
            }
            Principal principal = exchange.advanced().getRequest().getSourceContext().getPeerIdentity();
            String endpoint = authenticateForExchange(exchange, principal);
            if (endpoint == null) {
                return;
            }
            OptionSet options = exchange.getRequestOptions();
            if (options.getContentFormat() != EstProtocol.PKCS10) {
                exchange.respond(UNSUPPORTED_CONTENT_FORMAT);
                return;
            }
            byte[] csr = exchange.getRequestPayload();
            if (csr.length > EstProtocol.MAX_CSR_LENGTH) {
                exchange.respond(REQUEST_ENTITY_TOO_LARGE);
                return;
            }
            try {
                PublicKey key = EstCertificates.verifyCsr(csr, endpoint);
                submit(exchange, endpoint, csr, key);
            } catch (GeneralSecurityException | IOException e) {
                exchange.respond(BAD_REQUEST);
            }
        }

        private boolean checkTransportAndAccept(CoapExchange exchange) {
            if (!CoAP.COAP_SECURE_URI_SCHEME.equals(exchange.advanced().getEndpoint().getUri().getScheme())) {
                exchange.respond(NOT_FOUND);
                return false;
            }
            OptionSet options = exchange.getRequestOptions();
            if (options.hasAccept() && options.getAccept() != EstProtocol.CERTS_ONLY) {
                exchange.respond(NOT_ACCEPTABLE);
                return false;
            }
            return true;
        }

        private String authenticateForExchange(CoapExchange exchange, Principal principal) {
            if (profile == INITIAL && principal instanceof PreSharedKeyIdentity) {
                SecurityInfo info = securityStore.getByIdentity(((PreSharedKeyIdentity) principal).getIdentity());
                if (info != null && info.usePSK() && endpoints.contains(info.getEndpoint())) {
                    return info.getEndpoint();
                }
            } else if (profile != INITIAL && principal instanceof X509CertPath) {
                try {
                    return allowedEndpoint(exchange, authenticateCertificate(principal));
                } catch (GeneralSecurityException e) {
                    exchange.respond(FORBIDDEN);
                    return null;
                }
            } else {
                exchange.respond(UNAUTHORIZED);
                return null;
            }
            exchange.respond(FORBIDDEN);
            return null;
        }

        private String authenticateCertificate(Principal principal) throws GeneralSecurityException {
            if (EstProtocol.REENROLL.equals(getName())) {
                return authenticate(principal, OPERATIONAL);
            }
            try {
                return authenticate(principal, INITIAL);
            } catch (GeneralSecurityException e) {
                if (profile == null) {
                    return authenticate(principal, OPERATIONAL);
                }
                throw e;
            }
        }

        private String allowedEndpoint(CoapExchange exchange, String endpoint) {
            if (endpoint == null) {
                exchange.respond(FORBIDDEN);
            }
            return endpoint;
        }

        private void submit(CoapExchange exchange, String endpoint, byte[] csr, PublicKey key) {
            if (!inProgress.add(endpoint)) {
                exchange.respond(unavailable());
                return;
            }
            try {
                exchange.accept();
                executor.execute(() -> {
                    Response response;
                    try {
                        response = response(endpoint, csr, key);
                    } catch (RuntimeException e) {
                        LOG.error("Unexpected EST request failure", e);
                        response = new Response(BAD_GATEWAY);
                    } finally {
                        // Allow the next request before the client receives this response.
                        inProgress.remove(endpoint);
                    }
                    exchange.respond(response);
                });
            } catch (RejectedExecutionException e) {
                inProgress.remove(endpoint);
                exchange.respond(unavailable());
            }
        }

        private Response response(String endpoint, byte[] csr, PublicKey key) {
            try {
                List<X509Certificate> certificates;
                if (csr == null) {
                    certificates = authority.getCaCertificates(OPERATIONAL);
                    if (!certificates.contains(operationalIssuer)) {
                        throw new GeneralSecurityException("Unexpected operational issuing CA");
                    }
                } else {
                    List<X509Certificate> signed = authority.sign(profile, csr);
                    X509Certificate[] verified = EstCertificates.verifyIssued(signed,
                            Collections.singleton(issuer(profile)), endpoint, key);
                    certificates = new ArrayList<>();
                    certificates.add(verified[0]);
                    if (profile == INITIAL) {
                        for (int i = 1; i < verified.length; i++) {
                            certificates.add(verified[i]);
                        }
                    }
                }
                Response response = new Response(csr == null ? CONTENT : CHANGED);
                response.getOptions().setContentFormat(EstProtocol.CERTS_ONLY).setMaxAge(0);
                response.setPayload(EstCertificates.encodeCertsOnly(certificates));
                return response;
            } catch (CertificateAuthorityException e) {
                LOG.warn("Certificate authority returned {}", e.getReason());
                switch (e.getReason()) {
                case UNAVAILABLE:
                    return unavailable();
                case REJECTED:
                    return new Response(FORBIDDEN);
                default:
                    return new Response(BAD_GATEWAY);
                }
            } catch (GeneralSecurityException e) {
                LOG.warn("EST rejected the certificate authority response", e);
                return new Response(BAD_GATEWAY);
            }
        }
    }
}
