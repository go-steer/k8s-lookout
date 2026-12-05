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

package scan_test

// #882: a bare scan judges every kubernetes.io/tls Secret in scope for
// expiry. The eval's cert-expiry scenario — a TLS Secret about 48h from
// NotAfter that nothing in the cluster mounts — went unreported by
// `scan -A --cert-warn=336h`, because stage 2 only reached certificates
// through a flagged workload or an Ingress. Certificates are generated
// in-test; tls.key holds a placeholder that must never reach output.

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/go-steer/k8s-lookout/pkg/checks"
	"github.com/go-steer/k8s-lookout/pkg/checks/checktest"
	"github.com/go-steer/k8s-lookout/pkg/checks/scan"
	"github.com/go-steer/k8s-lookout/pkg/emit"
)

const placeholderKey = "SYNTHETIC-FIXTURE-NOT-A-KEY"

// tlsSecret is a kubernetes.io/tls Secret whose self-signed certificate
// expires at notAfter. The private key is discarded at generation.
func tlsSecret(t *testing.T, ns, name, cn string, notAfter time.Time) *corev1.Secret {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: cn},
		DNSNames:     []string{cn},
		NotBefore:    notAfter.Add(-90 * 24 * time.Hour),
		NotAfter:     notAfter,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name},
		Type:       corev1.SecretTypeTLS,
		Data: map[string][]byte{
			corev1.TLSCertKey:       pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
			corev1.TLSPrivateKeyKey: []byte(placeholderKey),
		},
	}
}

// mountingWorkload is ownedPods whose pod and templates mount secret.
func mountingWorkload(ns, name, secret string) []runtime.Object {
	objs := ownedPods(ns, name, 1)
	vol := []corev1.Volume{{Name: "tls", VolumeSource: corev1.VolumeSource{
		Secret: &corev1.SecretVolumeSource{SecretName: secret}}}}
	objs[0].(*appsv1.Deployment).Spec.Template.Spec.Volumes = vol
	objs[1].(*appsv1.ReplicaSet).Spec.Template.Spec.Volumes = vol
	objs[2].(*corev1.Pod).Spec.Volumes = vol
	return append(objs, &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "default"}})
}

func noKeyMaterial(t *testing.T, out string) {
	t.Helper()
	for _, leak := range []string{placeholderKey, "BEGIN CERTIFICATE", "MII"} {
		if strings.Contains(out, leak) {
			t.Errorf("output carries %q — certificate or key bytes must never enter a finding:\n%s", leak, out)
		}
	}
}

func TestScan_TLSSecretSweepFindsACertNothingMounts(t *testing.T) {
	objs := append(mountingWorkload("prod", "api", "api-tls"),
		tlsSecret(t, "prod", "api-tls", "api.example.com", testClock.Add(10*24*time.Hour)),
		tlsSecret(t, "edge", "lb-cert", "lb.example.com", testClock.Add(48*time.Hour)),
		tlsSecret(t, "edge", "far-cert", "far.example.com", testClock.Add(400*24*time.Hour)),
	)
	c := newScan(t, objs, stage("triage delta", emits()))
	res := checktest.Run(t, c, "--cert-warn=336h")
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d, stderr: %s", res.Code, res.Stderr)
	}
	want := []string{
		// Nothing flagged the api Deployment, so no drill-down reached
		// its certificate; the sweep does, and says who mounts it.
		`kind=edge.cert_expiring severity=warning namespace=prod kind_of_object=Secret name=api-tls reason=CertificateExpiringSoon message="certificate expires in 10d" check="state edges" referenced_by=Deployment/api subject=api.example.com sans=api.example.com not_after=2026-01-11T00:00:00Z days_left=10`,
		`kind=edge.cert_expiring severity=warning namespace=edge kind_of_object=Secret name=lb-cert reason=CertificateExpiringSoon message="certificate expires in 2d; nothing in the cluster references this Secret (pod volumes and env, Ingress tls), so its consumer, if any, is outside what lookout reads: an external load balancer or a Gateway listener" check="state edges" referenced_by=none subject=lb.example.com sans=lb.example.com not_after=2026-01-03T00:00:00Z days_left=2`,
	}
	for _, w := range want {
		if !strings.Contains(res.Stdout, w+"\n") {
			t.Errorf("stdout missing\n  %s\ngot:\n%s", w, res.Stdout)
		}
	}
	if strings.Contains(res.Stdout, "far-cert") {
		t.Errorf("a certificate outside --cert-warn was reported:\n%s", res.Stdout)
	}
	if !strings.Contains(res.Stdout, "drilldown=0") {
		t.Errorf("the sweep must not count as a drill-down:\n%s", res.Stdout)
	}
	noKeyMaterial(t, res.Stdout)
	if err := checktest.Verify(c, res.Stdout, emit.FormatLogfmt); err != nil {
		t.Errorf("output contract violated: %v", err)
	}

	// --namespace scopes the sweep with the rest of stage 2.
	scoped := checktest.Run(t, c, "--cert-warn=336h", "--namespace=prod")
	if strings.Contains(scoped.Stdout, "namespace=edge") {
		t.Errorf("--namespace=prod swept another namespace:\n%s", scoped.Stdout)
	}
	// --max-drilldown=0 disables stage 2 whole, the sweep with it.
	off := checktest.Run(t, c, "--cert-warn=336h", "--max-drilldown=0")
	if strings.Contains(off.Stdout, "kind=edge.cert_") {
		t.Errorf("--max-drilldown=0 still ran the TLS Secret sweep:\n%s", off.Stdout)
	}
}

// TestScan_TLSSecretSweepDoesNotDoubleReportADrilledCert: a flagged
// workload's drill-down reports its mounted certificate, naming the
// workload; the sweep reaches the same Secret and stays quiet.
func TestScan_TLSSecretSweepDoesNotDoubleReportADrilledCert(t *testing.T) {
	objs := append(mountingWorkload("prod", "api", "api-tls"),
		tlsSecret(t, "prod", "api-tls", "api.example.com", testClock.Add(-2*24*time.Hour)))
	c := newScan(t, objs, stage("triage delta", emits(crashloop("prod", "api-rs-0"))))
	res := checktest.Run(t, c)
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d, stderr: %s", res.Code, res.Stderr)
	}
	if got := strings.Count(res.Stdout, "kind=edge.cert_expired"); got != 1 {
		t.Errorf("edge.cert_expired reported %d times, want 1:\n%s", got, res.Stdout)
	}
	want := `kind=edge.cert_expired severity=critical namespace=prod kind_of_object=Secret name=api-tls reason=CertificateExpired message="certificate expired 2d ago" check="state edges" workload=Deployment/prod/api via=mount`
	if !strings.Contains(res.Stdout, want) {
		t.Errorf("the attributed finding should be the one kept, missing %q:\n%s", want, res.Stdout)
	}
}

// TestScan_TLSSecretSweepUnderViewRole: the built-in view role cannot
// list Secrets. The sweep's absence is an explicit read.unavailable
// record with the grant that fixes it, and the scan still answers.
func TestScan_TLSSecretSweepUnderViewRole(t *testing.T) {
	reg := checks.NewRegistry()
	reg.Register(stage("triage delta", emits()))
	client := fake.NewClientset(tlsSecret(t, "edge", "lb-cert", "lb.example.com", testClock.Add(48*time.Hour)))
	checktest.ViewRole(client)
	c := scan.New(scan.Deps{
		Registry: reg,
		Client:   func(context.Context) (kubernetes.Interface, error) { return client, nil },
		Now:      func() time.Time { return testClock },
	})
	res := checktest.Run(t, c)
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d, want 0; stderr: %s", res.Code, res.Stderr)
	}
	want := `kind=read.unavailable severity=info reason=ListForbidden message="forbidden: list secrets — namespaced, not granted by the built-in view role; grant list on secrets (core) via a ClusterRole or Role, as lookout's shipped ClusterRole does — the kubernetes.io/tls Secret expiry sweep did not run, so no certificate in scope was judged" check="state edges" resource=secrets`
	if !strings.Contains(res.Stdout, want) {
		t.Errorf("stdout missing\n  %s\ngot:\n%s", want, res.Stdout)
	}
	if !strings.Contains(res.Stdout, `unavailable="state edges"`) {
		t.Errorf("summary should name state edges in unavailable=:\n%s", res.Stdout)
	}
	checktest.VerifyContract(t, c)
}
