/*******************************************************************************
 * Copyright (c) 2026 the Leshan contributors.
 *
 * This program and the accompanying materials are made available under the
 * terms of the Eclipse Public License v2.0 and Eclipse Distribution License v1.0
 * which accompany this distribution.
 *******************************************************************************/
package org.eclipse.leshan.transport.californium.est;

import java.io.IOException;
import java.security.GeneralSecurityException;
import java.security.KeyPair;
import java.security.PublicKey;
import java.security.cert.CertPathBuilder;
import java.security.cert.CertStore;
import java.security.cert.CollectionCertStoreParameters;
import java.security.cert.PKIXBuilderParameters;
import java.security.cert.PKIXCertPathBuilderResult;
import java.security.cert.TrustAnchor;
import java.security.cert.X509CertSelector;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import org.bouncycastle.asn1.ASN1Encoding;
import org.bouncycastle.asn1.x500.RDN;
import org.bouncycastle.asn1.x500.X500Name;
import org.bouncycastle.asn1.x500.X500NameBuilder;
import org.bouncycastle.asn1.x500.style.BCStyle;
import org.bouncycastle.asn1.x9.X9ObjectIdentifiers;
import org.bouncycastle.cert.X509CertificateHolder;
import org.bouncycastle.cert.jcajce.JcaCertStore;
import org.bouncycastle.cert.jcajce.JcaX509CertificateConverter;
import org.bouncycastle.cms.CMSAbsentContent;
import org.bouncycastle.cms.CMSException;
import org.bouncycastle.cms.CMSSignedData;
import org.bouncycastle.cms.CMSSignedDataGenerator;
import org.bouncycastle.operator.OperatorCreationException;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;
import org.bouncycastle.operator.jcajce.JcaContentVerifierProviderBuilder;
import org.bouncycastle.pkcs.PKCSException;
import org.bouncycastle.pkcs.jcajce.JcaPKCS10CertificationRequest;
import org.bouncycastle.pkcs.jcajce.JcaPKCS10CertificationRequestBuilder;
import org.eclipse.leshan.core.security.certificate.util.X509CertUtil;

public final class EstCertificates {
    private EstCertificates() {
    }

    public static byte[] createCsr(String endpoint, KeyPair key) throws GeneralSecurityException, IOException {
        X500Name subject = new X500NameBuilder().addRDN(BCStyle.CN, endpoint).build();
        try {
            return new JcaPKCS10CertificationRequestBuilder(subject, key.getPublic())
                    .build(new JcaContentSignerBuilder("SHA256withECDSA").build(key.getPrivate())).getEncoded();
        } catch (OperatorCreationException e) {
            throw new GeneralSecurityException("Unable to sign EST CSR", e);
        }
    }

    public static PublicKey verifyCsr(byte[] der, String endpoint) throws GeneralSecurityException, IOException {
        if (der.length == 0 || der.length > EstProtocol.MAX_CSR_LENGTH) {
            throw new GeneralSecurityException("Invalid CSR size");
        }
        try {
            JcaPKCS10CertificationRequest csr = new JcaPKCS10CertificationRequest(der);
            if (!Arrays.equals(der, csr.toASN1Structure().getEncoded(ASN1Encoding.DER))
                    || !endpoint.equals(endpointName(csr.getSubject())) || csr.getAttributes().length != 0
                    || !X9ObjectIdentifiers.id_ecPublicKey
                            .equals(csr.getSubjectPublicKeyInfo().getAlgorithm().getAlgorithm())) {
                throw new GeneralSecurityException("CSR does not match the device certificate profile");
            }
            PublicKey key = csr.getPublicKey();
            if (!csr.isSignatureValid(new JcaContentVerifierProviderBuilder().build(key))) {
                throw new GeneralSecurityException("Invalid CSR signature");
            }
            return key;
        } catch (OperatorCreationException | PKCSException | IllegalArgumentException e) {
            throw new GeneralSecurityException("Invalid CSR", e);
        }
    }

    public static String endpointName(X509Certificate certificate) throws GeneralSecurityException {
        return endpointName(X500Name.getInstance(certificate.getSubjectX500Principal().getEncoded()));
    }

    private static String endpointName(X500Name subject) throws GeneralSecurityException {
        RDN[] rdns = subject.getRDNs();
        if (rdns.length != 1 || rdns[0].isMultiValued() || !BCStyle.CN.equals(rdns[0].getFirst().getType())) {
            throw new GeneralSecurityException("Expected a single endpoint CN");
        }
        String endpoint = rdns[0].getFirst().getValue().toString();
        if (endpoint.isEmpty() || endpoint.codePointCount(0, endpoint.length()) > 64) {
            throw new GeneralSecurityException("Invalid endpoint CN");
        }
        return endpoint;
    }

    public static byte[] encodeCertsOnly(Collection<X509Certificate> certificates) throws GeneralSecurityException {
        try {
            CMSSignedDataGenerator generator = new CMSSignedDataGenerator();
            generator.addCertificates(new JcaCertStore(certificates));
            return generator.generate(new CMSAbsentContent()).toASN1Structure().getEncoded(ASN1Encoding.DER);
        } catch (CMSException | IOException e) {
            throw new GeneralSecurityException("Unable to encode EST certificates", e);
        }
    }

    public static List<X509Certificate> decodeCertsOnly(byte[] der) throws GeneralSecurityException {
        try {
            CMSSignedData data = new CMSSignedData(der);
            if (!data.isCertificateManagementMessage()) {
                throw new GeneralSecurityException("Expected certs-only CMS");
            }
            JcaX509CertificateConverter converter = new JcaX509CertificateConverter();
            List<X509Certificate> certificates = new ArrayList<>();
            for (X509CertificateHolder holder : data.getCertificates().getMatches(null)) {
                certificates.add(converter.getCertificate(holder));
            }
            if (certificates.isEmpty()) {
                throw new GeneralSecurityException("Empty EST certificate response");
            }
            return certificates;
        } catch (CMSException | IllegalArgumentException e) {
            throw new GeneralSecurityException("Invalid EST certificate response", e);
        }
    }

    public static X509Certificate[] verifyClientChain(X509Certificate leaf, Collection<X509Certificate> chain,
            Collection<X509Certificate> issuers, String endpoint, PublicKey key) throws GeneralSecurityException {
        leaf.checkValidity();
        if (!endpoint.equals(endpointName(leaf)) || !key.equals(leaf.getPublicKey()) || leaf.getBasicConstraints() >= 0
                || leaf.getSubjectAlternativeNames() != null || !X509CertUtil.canBeUsedForAuthentication(leaf, true)
                || leaf.getExtendedKeyUsage() == null || !leaf.getExtendedKeyUsage().contains("1.3.6.1.5.5.7.3.2")) {
            throw new GeneralSecurityException("Certificate does not match the device certificate profile");
        }
        X509CertSelector selector = new X509CertSelector();
        selector.setCertificate(leaf);
        Set<TrustAnchor> anchors = issuers.stream().map(issuer -> new TrustAnchor(issuer, null))
                .collect(Collectors.toSet());
        PKIXBuilderParameters parameters = new PKIXBuilderParameters(anchors, selector);
        parameters.setRevocationEnabled(false);
        List<X509Certificate> certificates = new ArrayList<>(chain);
        certificates.add(leaf);
        parameters.addCertStore(CertStore.getInstance("Collection", new CollectionCertStoreParameters(certificates)));
        PKIXCertPathBuilderResult result = (PKIXCertPathBuilderResult) CertPathBuilder.getInstance("PKIX")
                .build(parameters);
        List<X509Certificate> ordered = X509CertUtil.toX509CertificatesList(result.getCertPath().getCertificates());
        X509Certificate issuer = result.getTrustAnchor().getTrustedCert();
        issuer.checkValidity();
        if (ordered.size() != 1 || !X509CertUtil.canBeUsedToVerifySignature(issuer)) {
            throw new GeneralSecurityException("Invalid or unexpected direct issuing CA");
        }
        if (!issuer.getSubjectX500Principal().equals(issuer.getIssuerX500Principal())) {
            ordered.add(issuer);
        }
        return ordered.toArray(new X509Certificate[0]);
    }

    public static X509Certificate[] verifyIssued(List<X509Certificate> certificates,
            Collection<X509Certificate> issuers, String endpoint, PublicKey key) throws GeneralSecurityException {
        X509Certificate leaf = null;
        for (X509Certificate candidate : certificates) {
            if (candidate.getPublicKey().equals(key)) {
                if (leaf != null && !leaf.equals(candidate)) {
                    throw new GeneralSecurityException("Multiple issued certificates for the CSR");
                }
                leaf = candidate;
            }
        }
        if (leaf == null) {
            throw new GeneralSecurityException("No certificate matches the CSR");
        }
        return verifyClientChain(leaf, certificates, issuers, endpoint, key);
    }
}
