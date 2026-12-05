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

package tlscert_test

// Certificates are generated in-test (self-signed, ECDSA): no committed
// certificate and no serialized private key.

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/url"
	"reflect"
	"testing"
	"time"

	"github.com/go-steer/k8s-lookout/pkg/tlscert"
)

var now = time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)

func certPEM(t *testing.T, tmpl *x509.Certificate) []byte {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	if tmpl.SerialNumber == nil {
		tmpl.SerialNumber = big.NewInt(1)
	}
	if tmpl.NotBefore.IsZero() {
		tmpl.NotBefore = tmpl.NotAfter.Add(-365 * 24 * time.Hour)
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

func TestEarliestPicksTheWeakestLinkOfABundle(t *testing.T) {
	far := certPEM(t, &x509.Certificate{Subject: pkix.Name{CommonName: "leaf"}, NotAfter: now.Add(90 * 24 * time.Hour)})
	near := certPEM(t, &x509.Certificate{Subject: pkix.Name{CommonName: "intermediate"}, NotAfter: now.Add(2 * 24 * time.Hour)})
	junk := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte("not der")})
	key := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: []byte("SYNTHETIC-FIXTURE-NOT-A-KEY")})

	bundle := append(append(append(append([]byte{}, key...), far...), junk...), near...)
	got := tlscert.Earliest(bundle)
	if got == nil || got.Subject.CommonName != "intermediate" {
		t.Fatalf("Earliest = %+v, want the intermediate expiring first", got)
	}
	for _, in := range [][]byte{nil, []byte("not pem at all"), key, junk} {
		if c := tlscert.Earliest(in); c != nil {
			t.Errorf("Earliest(%q) = %v, want nil", in, c.Subject)
		}
	}
}

func TestSubjectAndIssuerFallBackToTheDN(t *testing.T) {
	c := tlscert.Earliest(certPEM(t, &x509.Certificate{
		Subject:  pkix.Name{Organization: []string{"Example"}},
		NotAfter: now,
	}))
	if got := tlscert.Subject(c); got != "O=Example" {
		t.Errorf("Subject = %q, want the DN when there is no CN", got)
	}
	if got := tlscert.Issuer(c); got != "O=Example" {
		t.Errorf("Issuer = %q, want the DN (self-signed)", got)
	}
	c = tlscert.Earliest(certPEM(t, &x509.Certificate{Subject: pkix.Name{CommonName: "api.example.com"}, NotAfter: now}))
	if got := tlscert.Subject(c); got != "api.example.com" {
		t.Errorf("Subject = %q, want the CN", got)
	}
}

func TestSANsAreOrderedByType(t *testing.T) {
	u, _ := url.Parse("spiffe://example/ns/prod")
	c := tlscert.Earliest(certPEM(t, &x509.Certificate{
		NotAfter:       now,
		EmailAddresses: []string{"ops@example.com"},
		URIs:           []*url.URL{u},
		IPAddresses:    []net.IP{net.ParseIP("10.0.0.1")},
		DNSNames:       []string{"b.example.com", "a.example.com"},
	}))
	want := []string{"b.example.com", "a.example.com", "10.0.0.1", "spiffe://example/ns/prod", "ops@example.com"}
	if got := tlscert.SANs(c); !reflect.DeepEqual(got, want) {
		t.Errorf("SANs = %v, want %v", got, want)
	}
}
