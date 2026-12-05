// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package tlscert reads the facts an expiry countdown needs out of PEM
// certificate bytes: which certificate expires first, and the names it
// was issued for.
//
// One parser, shared by every surface that judges a kubernetes.io/tls
// Secret: the `expiry` sentinel source (expiry.warning) and the read
// path's `state edges` certificate checks, which `lookout scan` runs in
// its stage 2 (#882). Before it existed each side restated the few
// lines of x509 handling, and they had already drifted — the read path
// judged a bundle by its first block, the watch path by its earliest
// expiry — so the same Secret could read healthy on one surface and
// expiring on the other. Same shape as pkg/certmanager: pure, no client
// and no clock, facts out; what each surface DOES with them (latches,
// thresholds, severities) stays with the surface.
//
// Nothing here returns certificate bytes. The callers' findings carry
// names and timestamps only.
package tlscert

import (
	"crypto/x509"
	"encoding/pem"
)

// Earliest parses every CERTIFICATE block in pemBytes and returns the
// one expiring first: a bundle's countdown is its weakest link, since a
// chain stops verifying the moment any certificate in it lapses. Blocks
// of other types (a private key pasted into tls.crt) and blocks that do
// not parse are skipped. Nil when nothing parses.
func Earliest(pemBytes []byte) *x509.Certificate {
	var earliest *x509.Certificate
	rest := pemBytes
	for {
		var block *pem.Block
		block, rest = pem.Decode(rest)
		if block == nil {
			return earliest
		}
		if block.Type != "CERTIFICATE" {
			continue
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			continue
		}
		if earliest == nil || cert.NotAfter.Before(earliest.NotAfter) {
			earliest = cert
		}
	}
}

// Subject is the certificate's subject CN, or the whole subject DN
// when it has no CN (SAN-only certificates).
func Subject(cert *x509.Certificate) string {
	if cn := cert.Subject.CommonName; cn != "" {
		return cn
	}
	return cert.Subject.String()
}

// Issuer is the issuer CN, or the whole issuer DN when it has no CN.
func Issuer(cert *x509.Certificate) string {
	if cn := cert.Issuer.CommonName; cn != "" {
		return cn
	}
	return cert.Issuer.String()
}

// SANs lists the certificate's subject alternative names in a stable
// order: DNS names, then IP addresses, then URIs, then email addresses,
// each group in certificate order. Unbounded; a caller that renders
// them caps the list itself.
func SANs(cert *x509.Certificate) []string {
	out := make([]string, 0, len(cert.DNSNames)+len(cert.IPAddresses)+len(cert.URIs)+len(cert.EmailAddresses))
	out = append(out, cert.DNSNames...)
	for _, ip := range cert.IPAddresses {
		out = append(out, ip.String())
	}
	for _, u := range cert.URIs {
		out = append(out, u.String())
	}
	out = append(out, cert.EmailAddresses...)
	return out
}
