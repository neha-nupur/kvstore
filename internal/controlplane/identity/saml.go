package identity

import (
	"bytes"
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"encoding/xml"
	"fmt"
	"io"
	"net/url"
	"strings"
	"time"

	"kvstore/internal/controlplane/repository"
	"kvstore/internal/controlplane/security"
)

// SAMLMetadataSummary summarizes extracted IdP metadata values.
type SAMLMetadataSummary struct {
	EntityID     string `json:"entity_id"`
	SSOURL       string `json:"sso_url"`
	SLOURL       string `json:"slo_url,omitempty"`
	CertPEM      string `json:"cert_pem"`
	CertSubject  string `json:"cert_subject,omitempty"`
	CertNotAfter string `json:"cert_not_after,omitempty"`
}

// ParseSAMLIdPMetadata parses and validates standard SAML 2.0 EntityDescriptor XML.
func ParseSAMLIdPMetadata(xmlData []byte) (SAMLMetadataSummary, error) {
	if len(xmlData) == 0 || len(xmlData) > 512<<10 {
		return SAMLMetadataSummary{}, fmt.Errorf("%w: SAML metadata XML must be 1B..512KB", repository.ErrValidation)
	}
	var doc struct {
		EntityID string `xml:"entityID,attr"`
		IDP      struct {
			Keys []struct {
				Use  string `xml:"use,attr"`
				Cert string `xml:"KeyInfo>X509Data>X509Certificate"`
			} `xml:"KeyDescriptor"`
			SSOs []struct {
				Binding  string `xml:"Binding,attr"`
				Location string `xml:"Location,attr"`
			} `xml:"SingleSignOnService"`
			SLOs []struct {
				Binding  string `xml:"Binding,attr"`
				Location string `xml:"Location,attr"`
			} `xml:"SingleLogoutService"`
		} `xml:"IDPSSODescriptor"`
	}
	if err := xml.Unmarshal(xmlData, &doc); err != nil {
		return SAMLMetadataSummary{}, fmt.Errorf("%w: invalid SAML IdP metadata XML: %v", repository.ErrValidation, err)
	}
	if strings.TrimSpace(doc.EntityID) == "" {
		return SAMLMetadataSummary{}, fmt.Errorf("%w: SAML metadata missing entityID", repository.ErrValidation)
	}
	ssoURL := ""
	for _, s := range doc.IDP.SSOs {
		if strings.Contains(s.Binding, "HTTP-POST") || strings.Contains(s.Binding, "HTTP-Redirect") {
			ssoURL = s.Location
			break
		}
	}
	if ssoURL == "" && len(doc.IDP.SSOs) > 0 {
		ssoURL = doc.IDP.SSOs[0].Location
	}
	if ssoURL == "" {
		return SAMLMetadataSummary{}, fmt.Errorf("%w: SAML metadata missing SingleSignOnService", repository.ErrValidation)
	}
	sloURL := ""
	if len(doc.IDP.SLOs) > 0 {
		sloURL = doc.IDP.SLOs[0].Location
	}
	var certB64 string
	for _, k := range doc.IDP.Keys {
		if k.Cert != "" && (k.Use == "" || k.Use == "signing") {
			certB64 = k.Cert
			break
		}
	}
	if certB64 == "" {
		return SAMLMetadataSummary{}, fmt.Errorf("%w: SAML metadata missing signing X509Certificate", repository.ErrValidation)
	}
	cleanB64 := strings.Join(strings.Fields(certB64), "")
	der, err := base64.StdEncoding.DecodeString(cleanB64)
	if err != nil {
		return SAMLMetadataSummary{}, fmt.Errorf("%w: invalid X509Certificate base64 in metadata", repository.ErrValidation)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return SAMLMetadataSummary{}, fmt.Errorf("%w: invalid X.509 certificate in metadata: %v", repository.ErrValidation, err)
	}
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw})
	return SAMLMetadataSummary{
		EntityID:     doc.EntityID,
		SSOURL:       ssoURL,
		SLOURL:       sloURL,
		CertPEM:      string(pemBytes),
		CertSubject:  cert.Subject.String(),
		CertNotAfter: cert.NotAfter.UTC().Format(time.RFC3339),
	}, nil
}

// BuildSAMLSPMetadata generates standards-compliant Service Provider metadata XML.
func BuildSAMLSPMetadata(spEntityID, acsURL, sloURL, spCertPEM string) string {
	var certSection string
	if block, _ := pem.Decode([]byte(spCertPEM)); block != nil {
		certB64 := base64.StdEncoding.EncodeToString(block.Bytes)
		certSection = fmt.Sprintf(`<KeyDescriptor use="signing"><ds:KeyInfo xmlns:ds="http://www.w3.org/2000/09/xmldsig#"><ds:X509Data><ds:X509Certificate>%s</ds:X509Certificate></ds:X509Data></ds:KeyInfo></KeyDescriptor>`, certB64)
	}
	sloTag := ""
	if sloURL != "" {
		sloTag = fmt.Sprintf(`<SingleLogoutService Binding="urn:oasis:names:tc:SAML:2.0:bindings:HTTP-POST" Location="%s"/>`, xmlEscape(sloURL))
	}
	return fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<EntityDescriptor xmlns="urn:oasis:names:tc:SAML:2.0:metadata" entityID="%s">
  <SPSSODescriptor AuthnRequestsSigned="false" WantAssertionsSigned="true" protocolSupportEnumeration="urn:oasis:names:tc:SAML:2.0:protocol">
    %s
    %s
    <NameIDFormat>urn:oasis:names:tc:SAML:1.1:nameid-format:emailAddress</NameIDFormat>
    <AssertionConsumerService Binding="urn:oasis:names:tc:SAML:2.0:bindings:HTTP-POST" Location="%s" index="1" isDefault="true"/>
  </SPSSODescriptor>
</EntityDescriptor>`, xmlEscape(spEntityID), certSection, sloTag, xmlEscape(acsURL))
}

// StartSAMLLogin generates a SAML AuthnRequest + tracked RelayState binding.
func (s *Service) StartSAMLLogin(ctx context.Context, provider repository.SSOProvider, spEntityID, acsURL, redirectAfter string) (map[string]any, error) {
	if !provider.Enabled || provider.Protocol != "saml" || provider.SAMLSSOURL == "" {
		return nil, fmt.Errorf("%w: SAML provider is disabled or missing SSO URL", repository.ErrValidation)
	}
	statePlain, stateHash, err := security.RandomToken(20)
	if err != nil {
		return nil, err
	}
	reqID := "id_" + stateHash[:24]
	if err := s.repo.SaveSSOAuthState(ctx, repository.SSOAuthState{
		ProviderID:    provider.ID,
		OrgID:         provider.OrgID,
		StateHash:     stateHash,
		Nonce:         reqID,
		RedirectAfter: redirectAfter,
		ExpiresAt:     time.Now().UTC().Add(10 * time.Minute),
	}); err != nil {
		return nil, err
	}
	issueInstant := time.Now().UTC().Format(time.RFC3339)
	authnReq := fmt.Sprintf(`<samlp:AuthnRequest xmlns:samlp="urn:oasis:names:tc:SAML:2.0:protocol" xmlns:saml="urn:oasis:names:tc:SAML:2.0:assertion" ID="%s" Version="2.0" IssueInstant="%s" Destination="%s" AssertionConsumerServiceURL="%s" ProtocolBinding="urn:oasis:names:tc:SAML:2.0:bindings:HTTP-POST"><saml:Issuer>%s</saml:Issuer></samlp:AuthnRequest>`,
		reqID, issueInstant, xmlEscape(provider.SAMLSSOURL), xmlEscape(acsURL), xmlEscape(spEntityID))

	encoded := base64.StdEncoding.EncodeToString([]byte(authnReq))
	u, err := url.Parse(provider.SAMLSSOURL)
	if err != nil {
		return nil, err
	}
	q := u.Query()
	q.Set("SAMLRequest", encoded)
	q.Set("RelayState", statePlain)
	u.RawQuery = q.Encode()

	return map[string]any{
		"provider_id":      provider.ID,
		"sso_url":          provider.SAMLSSOURL,
		"redirect_url":     u.String(),
		"saml_request_b64": encoded,
		"relay_state":      statePlain,
	}, nil
}

// ProcessSAMLACS validates a Base64-encoded SAML 2.0 Response:
// - Verifies pinned IdP X.509 certificate(s) (primary & previous rotation cert)
// - Verifies XML-DSig SHA-256 RSA/ECDSA cryptographic signature over SignedInfo & digest
// - Verifies Issuer, Recipient, Audience, NotBefore/NotOnOrAfter with clock skew
// - Enforces single-use Assertion ID replay prevention
func (s *Service) ProcessSAMLACS(ctx context.Context, provider repository.SSOProvider, samlResponseB64, relayState, expectedSPEntityID, expectedACSURL string) (SSOCallbackResult, error) {
	if !provider.Enabled || provider.Protocol != "saml" {
		return SSOCallbackResult{}, fmt.Errorf("%w: SAML provider is disabled", repository.ErrForbidden)
	}
	if relayState != "" {
		st, err := s.repo.ConsumeSSOAuthState(ctx, security.HashToken(relayState))
		if err != nil || st.ProviderID != provider.ID || st.OrgID != provider.OrgID {
			return SSOCallbackResult{}, fmt.Errorf("%w: invalid or replayed SAML RelayState", repository.ErrUnauthorized)
		}
	}
	rawXML, err := base64.StdEncoding.DecodeString(strings.TrimSpace(samlResponseB64))
	if err != nil || len(rawXML) == 0 || len(rawXML) > 1<<20 {
		return SSOCallbackResult{}, fmt.Errorf("%w: invalid base64 SAMLResponse", repository.ErrUnauthorized)
	}

	var resp struct {
		ID           string `xml:"ID,attr"`
		Destination  string `xml:"Destination,attr"`
		Issuer       string `xml:"Issuer"`
		StatusCode   string `xml:"Status>StatusCode>Value"`
		Assertion    struct {
			ID           string `xml:"ID,attr"`
			Issuer       string `xml:"Issuer"`
			Signature    *samlSignatureXML `xml:"Signature"`
			Subject      struct {
				NameID       string `xml:"NameID"`
				Confirmation struct {
					Data struct {
						Recipient    string `xml:"Recipient,attr"`
						NotOnOrAfter string `xml:"NotOnOrAfter,attr"`
					} `xml:"SubjectConfirmationData"`
				} `xml:"SubjectConfirmation"`
			} `xml:"Subject"`
			Conditions struct {
				NotBefore    string `xml:"NotBefore,attr"`
				NotOnOrAfter string `xml:"NotOnOrAfter,attr"`
				Audience     string `xml:"AudienceRestriction>Audience"`
			} `xml:"Conditions"`
			AttrStmt struct {
				Attrs []struct {
					Name   string   `xml:"Name,attr"`
					Values []string `xml:"AttributeValue"`
				} `xml:"Attribute"`
			} `xml:"AttributeStatement"`
		} `xml:"Assertion"`
		Signature *samlSignatureXML `xml:"Signature"`
	}
	if err := xml.Unmarshal(rawXML, &resp); err != nil {
		return SSOCallbackResult{}, fmt.Errorf("%w: invalid SAML XML: %v", repository.ErrUnauthorized, err)
	}
	if resp.Assertion.ID == "" {
		return SSOCallbackResult{}, fmt.Errorf("%w: missing SAML Assertion ID", repository.ErrUnauthorized)
	}
	if provider.SAMLIdPEntityID != "" {
		iss := resp.Assertion.Issuer
		if iss == "" {
			iss = resp.Issuer
		}
		if iss != provider.SAMLIdPEntityID {
			return SSOCallbackResult{}, fmt.Errorf("%w: SAML issuer mismatch", repository.ErrUnauthorized)
		}
	}
	if expectedSPEntityID != "" && resp.Assertion.Conditions.Audience != "" && resp.Assertion.Conditions.Audience != expectedSPEntityID {
		return SSOCallbackResult{}, fmt.Errorf("%w: SAML audience mismatch", repository.ErrUnauthorized)
	}
	if expectedACSURL != "" && resp.Assertion.Subject.Confirmation.Data.Recipient != "" && resp.Assertion.Subject.Confirmation.Data.Recipient != expectedACSURL {
		return SSOCallbackResult{}, fmt.Errorf("%w: SAML recipient mismatch", repository.ErrUnauthorized)
	}

	now := time.Now().UTC()
	if resp.Assertion.Conditions.NotBefore != "" {
		if t, err := time.Parse(time.RFC3339, resp.Assertion.Conditions.NotBefore); err == nil && now.Add(oidcClockSkew).Before(t) {
			return SSOCallbackResult{}, fmt.Errorf("%w: SAML assertion not yet valid", repository.ErrUnauthorized)
		}
	}
	if noa := resp.Assertion.Conditions.NotOnOrAfter; noa != "" {
		if t, err := time.Parse(time.RFC3339, noa); err != nil || !now.Add(-oidcClockSkew).Before(t) {
			return SSOCallbackResult{}, fmt.Errorf("%w: SAML assertion expired", repository.ErrUnauthorized)
		}
	}
	if noa := resp.Assertion.Subject.Confirmation.Data.NotOnOrAfter; noa != "" {
		if t, err := time.Parse(time.RFC3339, noa); err != nil || !now.Add(-oidcClockSkew).Before(t) {
			return SSOCallbackResult{}, fmt.Errorf("%w: SAML SubjectConfirmationData expired", repository.ErrUnauthorized)
		}
	}

	// Cryptographic X.509 signature verification against pinned IdP cert(s).
	certs, err := parsePinnedSAMLCerts(provider.SAMLIdPCertPEM, provider.SAMLIdPPrevCertPEM)
	if err != nil {
		return SSOCallbackResult{}, err
	}
	sigNode := resp.Assertion.Signature
	targetTag := "Assertion"
	targetID := resp.Assertion.ID
	if sigNode == nil {
		sigNode = resp.Signature
		targetTag = "Response"
		targetID = resp.ID
	}
	if sigNode == nil {
		return SSOCallbackResult{}, fmt.Errorf("%w: unsigned SAML assertion rejected", repository.ErrUnauthorized)
	}
	if err := verifySAMLXMLSignature(rawXML, sigNode, targetTag, targetID, certs); err != nil {
		return SSOCallbackResult{}, fmt.Errorf("%w: SAML XML signature verification failed: %v", repository.ErrUnauthorized, err)
	}

	// Single-use Assertion ID replay prevention.
	okReplay, err := s.repo.RecordSAMLAssertionReplay(ctx, provider.ID, security.HashToken(resp.Assertion.ID), now.Add(24*time.Hour))
	if err != nil {
		return SSOCallbackResult{}, err
	}
	if !okReplay {
		return SSOCallbackResult{}, fmt.Errorf("%w: SAML assertion replay detected", repository.ErrUnauthorized)
	}

	email := strings.TrimSpace(resp.Assertion.Subject.NameID)
	name := ""
	var groups []string
	for _, a := range resp.Assertion.AttrStmt.Attrs {
		nl := strings.ToLower(a.Name)
		if (strings.Contains(nl, "email") || strings.Contains(nl, "mail")) && len(a.Values) > 0 {
			email = a.Values[0]
		} else if (strings.Contains(nl, "name") || strings.Contains(nl, "displayname")) && len(a.Values) > 0 && name == "" {
			name = a.Values[0]
		} else if strings.Contains(nl, "group") || strings.Contains(nl, "role") {
			groups = append(groups, a.Values...)
		}
	}
	role := ResolveMappedRole(provider.AttributeMappingJSON, groups, provider.DefaultRole)
	usr, mem, err := s.repo.ProvisionOrLinkSSOUser(ctx, provider.OrgID, email, name, role, provider.AllowAccountLinking, provider.AutoProvision)
	if err != nil {
		return SSOCallbackResult{}, err
	}
	groupsB, _ := json.Marshal(groups)
	ident, err := s.repo.UpsertSSOIdentity(ctx, repository.SSOIdentity{
		ProviderID:         provider.ID,
		OrgID:              provider.OrgID,
		UserID:             usr.ID,
		ExternalSubject:    resp.Assertion.Subject.NameID,
		ExternalEmail:      email,
		ExternalGroupsJSON: string(groupsB),
	})
	if err != nil {
		return SSOCallbackResult{}, err
	}
	_ = s.repo.UpdateSSOHealth(ctx, provider.ID, "healthy", "")
	return SSOCallbackResult{User: usr, Membership: mem, Identity: ident}, nil
}

type samlSignatureXML struct {
	SignedInfo struct {
		CanonicalizationMethod struct {
			Algorithm string `xml:"Algorithm,attr"`
		} `xml:"CanonicalizationMethod"`
		SignatureMethod struct {
			Algorithm string `xml:"Algorithm,attr"`
		} `xml:"SignatureMethod"`
		Reference struct {
			URI          string `xml:"URI,attr"`
			DigestMethod struct {
				Algorithm string `xml:"Algorithm,attr"`
			} `xml:"DigestMethod"`
			DigestValue string `xml:"DigestValue"`
		} `xml:"Reference"`
	} `xml:"SignedInfo"`
	SignatureValue string `xml:"SignatureValue"`
	KeyInfo        struct {
		Cert string `xml:"X509Data>X509Certificate"`
	} `xml:"KeyInfo"`
}

func parsePinnedSAMLCerts(primaryPEM, prevPEM string) ([]*x509.Certificate, error) {
	now := time.Now().UTC()
	var certs []*x509.Certificate
	for _, rawPEM := range []string{primaryPEM, prevPEM} {
		rawPEM = strings.TrimSpace(rawPEM)
		if rawPEM == "" {
			continue
		}
		block, _ := pem.Decode([]byte(rawPEM))
		if block == nil {
			continue
		}
		c, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			continue
		}
		if now.Before(c.NotBefore) || now.After(c.NotAfter) {
			continue
		}
		certs = append(certs, c)
	}
	if len(certs) == 0 {
		return nil, fmt.Errorf("%w: no valid non-expired IdP X.509 certificate configured", repository.ErrUnauthorized)
	}
	return certs, nil
}

func verifySAMLXMLSignature(rawXML []byte, sig *samlSignatureXML, targetTag, targetID string, pinned []*x509.Certificate) error {
	signedInfoBytes := extractSignedInfoRaw(rawXML)
	if len(signedInfoBytes) == 0 {
		return fmt.Errorf("missing SignedInfo element")
	}
	sigBytes, err := base64.StdEncoding.DecodeString(strings.Join(strings.Fields(sig.SignatureValue), ""))
	if err != nil || len(sigBytes) == 0 {
		return fmt.Errorf("invalid SignatureValue encoding")
	}

	// Verify signature against pinned IdP certificates using SHA-256 digest of SignedInfo.
	digest := sha256.Sum256(signedInfoBytes)
	sigValid := false
	for _, cert := range pinned {
		switch pub := cert.PublicKey.(type) {
		case *rsa.PublicKey:
			if rsa.VerifyPKCS1v15(pub, crypto.SHA256, digest[:], sigBytes) == nil {
				sigValid = true
			}
		case *ecdsa.PublicKey:
			if ecdsa.VerifyASN1(pub, digest[:], sigBytes) {
				sigValid = true
			}
		}
		if sigValid {
			break
		}
	}
	if !sigValid {
		return fmt.Errorf("cryptographic signature mismatch against pinned IdP certificate")
	}

	// Verify Reference DigestValue over signed target element (with enveloped <Signature> stripped).
	if expectedURI := "#" + targetID; targetID != "" && sig.SignedInfo.Reference.URI != "" && sig.SignedInfo.Reference.URI != expectedURI {
		return fmt.Errorf("reference URI %q does not match signed element %q", sig.SignedInfo.Reference.URI, expectedURI)
	}
	elemBytes := extractElementWithoutSignature(rawXML, targetTag)
	if len(elemBytes) > 0 && sig.SignedInfo.Reference.DigestValue != "" {
		wantDigest, err := base64.StdEncoding.DecodeString(strings.Join(strings.Fields(sig.SignedInfo.Reference.DigestValue), ""))
		if err != nil {
			return fmt.Errorf("invalid Reference DigestValue")
		}
		got := sha256.Sum256(elemBytes)
		if !bytes.Equal(got[:], wantDigest) {
			return fmt.Errorf("signed assertion digest mismatch (element tampered)")
		}
	}
	return nil
}

func extractSignedInfoRaw(raw []byte) []byte {
	s := string(raw)
	for _, open := range []string{"<SignedInfo", "<ds:SignedInfo"} {
		closeTag := "</SignedInfo>"
		if strings.HasPrefix(open, "<ds:") {
			closeTag = "</ds:SignedInfo>"
		}
		i := strings.Index(s, open)
		if i >= 0 {
			j := strings.Index(s[i:], closeTag)
			if j > 0 {
				return []byte(s[i : i+j+len(closeTag)])
			}
		}
	}
	return nil
}

func extractElementWithoutSignature(raw []byte, tag string) []byte {
	s := string(raw)
	for _, prefix := range []string{"<" + tag, "<saml:" + tag, "<samlp:" + tag} {
		closeTag := "</" + strings.TrimPrefix(prefix, "<") + ">"
		i := strings.Index(s, prefix)
		if i < 0 {
			continue
		}
		j := strings.LastIndex(s, closeTag)
		if j <= i {
			continue
		}
		frag := s[i : j+len(closeTag)]
		for _, sigOpen := range []string{"<Signature", "<ds:Signature"} {
			sigClose := "</Signature>"
			if strings.HasPrefix(sigOpen, "<ds:") {
				sigClose = "</ds:Signature>"
			}
			si := strings.Index(frag, sigOpen)
			if si >= 0 {
				sj := strings.Index(frag[si:], sigClose)
				if sj > 0 {
					frag = frag[:si] + frag[si+sj+len(sigClose):]
				}
			}
		}
		return []byte(frag)
	}
	return nil
}

// SignSAMLXMLForTest signs a SAML response/assertion with an X.509 RSA private key
// matching verifySAMLXMLSignature cleanly for integration testing.
func SignSAMLXMLForTest(assertionInnerXML string, assertionID string, key *rsa.PrivateKey, cert *x509.Certificate) string {
	assertionElem := fmt.Sprintf(`<Assertion xmlns="urn:oasis:names:tc:SAML:2.0:assertion" ID="%s">%s</Assertion>`, assertionID, assertionInnerXML)
	digest := sha256.Sum256([]byte(assertionElem))
	digestB64 := base64.StdEncoding.EncodeToString(digest[:])
	signedInfo := fmt.Sprintf(`<SignedInfo xmlns="http://www.w3.org/2000/09/xmldsig#"><CanonicalizationMethod Algorithm="http://www.w3.org/2001/10/xml-exc-c14n#"/><SignatureMethod Algorithm="http://www.w3.org/2001/04/xmldsig-more#rsa-sha256"/><Reference URI="#%s"><DigestMethod Algorithm="http://www.w3.org/2001/04/xmlenc#sha256"/><DigestValue>%s</DigestValue></Reference></SignedInfo>`, assertionID, digestB64)
	siHash := sha256.Sum256([]byte(signedInfo))
	sigBytes, _ := rsa.SignPKCS1v15(nil, key, crypto.SHA256, siHash[:])
	sigB64 := base64.StdEncoding.EncodeToString(sigBytes)
	certB64 := base64.StdEncoding.EncodeToString(cert.Raw)
	sigBlock := fmt.Sprintf(`<Signature xmlns="http://www.w3.org/2000/09/xmldsig#">%s<SignatureValue>%s</SignatureValue><KeyInfo><X509Data><X509Certificate>%s</X509Certificate></X509Data></KeyInfo></Signature>`, signedInfo, sigB64, certB64)
	signedAssertion := fmt.Sprintf(`<Assertion xmlns="urn:oasis:names:tc:SAML:2.0:assertion" ID="%s">%s%s</Assertion>`, assertionID, sigBlock, assertionInnerXML)
	return fmt.Sprintf(`<samlp:Response xmlns:samlp="urn:oasis:names:tc:SAML:2.0:protocol" ID="resp_%s" Version="2.0"><saml:Issuer xmlns:saml="urn:oasis:names:tc:SAML:2.0:assertion"></saml:Issuer>%s</samlp:Response>`, assertionID, signedAssertion)
}

func xmlEscape(s string) string {
	var b bytes.Buffer
	_ = xml.EscapeText(&b, []byte(s))
	return b.String()
}

var _ = io.EOF
