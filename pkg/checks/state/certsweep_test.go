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

package state_test

// The target-free TLS Secret sweep (#882): every kubernetes.io/tls
// Secret in scope is judged for expiry, whether or not a workload or an
// Ingress reaches it. Fixtures reuse edges_test.go's healthy cluster
// and in-test certificates.

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/go-steer/k8s-lookout/pkg/checks/checktest"
	"github.com/go-steer/k8s-lookout/pkg/checks/state"
	"github.com/go-steer/k8s-lookout/pkg/emit"
)

// syntheticKey is the placeholder the fixtures put in tls.key; it must
// never reach output.
const syntheticKey = "SYNTHETIC-FIXTURE-NOT-A-KEY"

func tlsSecretIn(namespace, name string, crt []byte) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name},
		Type:       corev1.SecretTypeTLS,
		Data: map[string][]byte{
			corev1.TLSCertKey:       crt,
			corev1.TLSPrivateKeyKey: []byte(syntheticKey),
		},
	}
}

// sweepFixture is the healthy cluster plus a second namespace, "edge",
// holding the certificates nothing in "prod" reaches.
func sweepFixture(t *testing.T) *cluster {
	t.Helper()
	c := healthy(t)
	// Mounted by the api pods and named by the api Ingress: the
	// workload pass reports it, and the sweep must not report it again.
	c.secTLS = tlsSecret(t, "api-tls", "api.example.com", fixedNow.Add(15*24*time.Hour))
	c.extra = append(c.extra,
		&corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: "edge", Name: "default"}},
		// The eval's cert-expiry scenario: served by an external load
		// balancer, mounted by nothing.
		tlsSecretIn("edge", "lb-cert", newTestCertSANs(t, "lb.example.com", fixedNow.Add(2*24*time.Hour),
			"lb.example.com", "www.example.com")),
		tlsSecretIn("edge", "old-cert", newTestCert(t, "old.example.com", fixedNow.Add(-10*24*time.Hour))),
		tlsSecretIn("edge", "empty-cert", nil),
		tlsSecretIn("edge", "far-cert", newTestCert(t, "far.example.com", fixedNow.Add(200*24*time.Hour))),
		// Same bytes as a broken cert, but not kubernetes.io/tls: out
		// of the sweep's scope.
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Namespace: "edge", Name: "opaque"},
			Type:       corev1.SecretTypeOpaque,
			Data:       map[string][]byte{corev1.TLSCertKey: []byte("not a certificate")},
		},
		// Mounted by a CronJob that has no pod right now: referenced
		// through its template, so expired stays critical.
		tlsSecretIn("edge", "job-cert", newTestCert(t, "job.example.com", fixedNow.Add(-3*24*time.Hour))),
		&batchv1.CronJob{
			ObjectMeta: metav1.ObjectMeta{Namespace: "edge", Name: "rotate"},
			Spec: batchv1.CronJobSpec{JobTemplate: batchv1.JobTemplateSpec{Spec: batchv1.JobSpec{
				Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "rotate"}},
					Volumes: []corev1.Volume{{Name: "certs", VolumeSource: corev1.VolumeSource{
						Projected: &corev1.ProjectedVolumeSource{Sources: []corev1.VolumeProjection{{
							Secret: &corev1.SecretProjection{LocalObjectReference: corev1.LocalObjectReference{Name: "job-cert"}},
						}}},
					}}},
				}},
			}}},
		},
	)
	return c
}

func runLines(t *testing.T, res checktest.Result) []string {
	t.Helper()
	if res.Code != emit.ExitData {
		t.Fatalf("exit %d, stderr: %s", res.Code, res.Stderr)
	}
	for _, leak := range []string{syntheticKey, "BEGIN CERTIFICATE", "MII"} {
		if strings.Contains(res.Stdout, leak) {
			t.Errorf("output carries %q — certificate or key bytes must never enter a finding:\n%s", leak, res.Stdout)
		}
	}
	lines := strings.Split(strings.TrimSuffix(res.Stdout, "\n"), "\n")
	if len(lines) == 0 || !strings.HasPrefix(lines[len(lines)-1], "scanned=") {
		t.Fatalf("no summary line: %q", res.Stdout)
	}
	return lines[:len(lines)-1]
}

func TestEdgesTLSSecretSweep(t *testing.T) {
	c := sweepFixture(t)
	got := runLines(t, checktest.Run(t, testCommand(c.objects()...), "-A"))
	wantFindings(t, got, []string{
		`kind=edge.cert_expiring severity=warning namespace=prod kind_of_object=Secret name=api-tls reason=CertificateExpiringSoon message="certificate expires in 15d" workload=Deployment/prod/api via=mount ingress=api subject=api.example.com not_after=2026-07-16T00:00:00Z days_left=15`,
		`kind=edge.cert_invalid severity=info namespace=edge kind_of_object=Secret name=empty-cert reason=InvalidCertificate message="tls.crt does not contain a parseable X.509 certificate; nothing in the cluster references this Secret (pod volumes and env, Ingress tls), so its consumer, if any, is outside what lookout reads: an external load balancer or a Gateway listener" referenced_by=none`,
		`kind=edge.cert_expired severity=critical namespace=edge kind_of_object=Secret name=job-cert reason=CertificateExpired message="certificate expired 3d ago" referenced_by=CronJob/rotate subject=job.example.com not_after=2026-06-28T00:00:00Z days_left=-3`,
		`kind=edge.cert_expiring severity=warning namespace=edge kind_of_object=Secret name=lb-cert reason=CertificateExpiringSoon message="certificate expires in 2d; nothing in the cluster references this Secret (pod volumes and env, Ingress tls), so its consumer, if any, is outside what lookout reads: an external load balancer or a Gateway listener" referenced_by=none subject=lb.example.com sans=lb.example.com,www.example.com not_after=2026-07-03T00:00:00Z days_left=2`,
		`kind=edge.cert_expired severity=warning namespace=edge kind_of_object=Secret name=old-cert reason=CertificateExpired message="certificate expired 10d ago; nothing in the cluster references this Secret (pod volumes and env, Ingress tls), so its consumer, if any, is outside what lookout reads: an external load balancer or a Gateway listener" referenced_by=none subject=old.example.com not_after=2026-06-21T00:00:00Z days_left=-10`,
	})
}

func TestEdgesTLSSecretSweepHonorsScopeAndWindow(t *testing.T) {
	c := sweepFixture(t)

	t.Run("--namespace keeps the sweep in that namespace", func(t *testing.T) {
		got := runLines(t, checktest.Run(t, testCommand(c.objects()...), "--namespace=prod"))
		for _, l := range got {
			if strings.Contains(l, "namespace=edge") {
				t.Errorf("--namespace=prod reported a Secret from another namespace:\n%s", l)
			}
		}
		if len(got) != 1 || !strings.Contains(got[0], "name=api-tls") {
			t.Errorf("--namespace=prod: want only api-tls, got:\n%s", strings.Join(got, "\n"))
		}
	})

	t.Run("a workload target does not sweep", func(t *testing.T) {
		got := findings(t, c)
		for _, l := range got {
			if strings.Contains(l, "referenced_by=") {
				t.Errorf("--workload ran the TLS Secret sweep:\n%s", l)
			}
		}
	})

	t.Run("--cert-warn bounds the expiring window", func(t *testing.T) {
		got := runLines(t, checktest.Run(t, testCommand(c.objects()...), "-A", "--cert-warn=24h"))
		joined := strings.Join(got, "\n")
		for _, quiet := range []string{"name=lb-cert", "name=api-tls"} {
			if strings.Contains(joined, quiet) {
				t.Errorf("--cert-warn=24h still reported %s:\n%s", quiet, joined)
			}
		}
		for _, loud := range []string{"name=old-cert", "name=job-cert", "name=empty-cert"} {
			if !strings.Contains(joined, loud) {
				t.Errorf("--cert-warn=24h dropped %s, which is expired or unparseable whatever the window:\n%s", loud, joined)
			}
		}
	})

	t.Run("contract", func(t *testing.T) {
		checktest.VerifyContract(t, testCommand(c.objects()...), "-A")
	})
}

// TestEdgesTLSSecretSweepDefersToTheWorkloadPass: a certificate a pod
// reaches — through a volume its template lacks, or a bare pod's
// envFrom — is reported once, by the workload pass that names the
// workload, never again by the sweep; and a long SAN list is capped.
func TestEdgesTLSSecretSweepDefersToTheWorkloadPass(t *testing.T) {
	c := healthy(t)
	// A volume the api pods carry but their template does not (an
	// admission webhook injected it): attributed to the Deployment.
	c.podA.Spec.Volumes = append(c.podA.Spec.Volumes, corev1.Volume{Name: "injected", VolumeSource: corev1.VolumeSource{
		Secret: &corev1.SecretVolumeSource{SecretName: "mesh-cert"}}})
	c.extra = append(c.extra,
		tlsSecretIn(ns, "mesh-cert", newTestCertSANs(t, "mesh", fixedNow.Add(5*24*time.Hour),
			"a.example.com", "b.example.com", "c.example.com", "d.example.com", "e.example.com", "f.example.com", "g.example.com")),
		tlsSecretIn(ns, "debug-cert", newTestCert(t, "debug", fixedNow.Add(5*24*time.Hour))),
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "debug"},
			Spec: corev1.PodSpec{
				ServiceAccountName: "api-sa",
				Containers: []corev1.Container{{Name: "debug", EnvFrom: []corev1.EnvFromSource{{
					SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "debug-cert"}}}}}},
			},
		},
	)
	got := runLines(t, checktest.Run(t, testCommand(c.objects()...), "--namespace=prod"))
	wantFindings(t, got, []string{
		`kind=edge.cert_expiring severity=warning namespace=prod kind_of_object=Secret name=mesh-cert reason=CertificateExpiringSoon message="certificate expires in 5d" workload=Deployment/prod/api via=mount subject=mesh sans="a.example.com,b.example.com,c.example.com,d.example.com,e.example.com,+2 more" not_after=2026-07-06T00:00:00Z days_left=5`,
		`kind=edge.cert_expiring severity=warning namespace=prod kind_of_object=Secret name=debug-cert reason=CertificateExpiringSoon message="certificate expires in 5d" workload=Pod/prod/debug via=mount subject=debug not_after=2026-07-06T00:00:00Z days_left=5`,
	})
}

// TestEdgesTLSSecretSweepUnknownReferrers: when the pods List is
// refused, "nothing references it" cannot be claimed, so the sweep says
// unknown and keeps the referenced severity.
func TestEdgesTLSSecretSweepUnknownReferrers(t *testing.T) {
	cs := fake.NewClientset(
		tlsSecretIn("edge", "old-cert", newTestCert(t, "old.example.com", fixedNow.Add(-10*24*time.Hour))),
	)
	cs.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "", errors.New("cannot list resource"))
	})
	cmd := state.EdgesCommand(state.Deps{
		Client: func(context.Context) (kubernetes.Interface, error) { return cs, nil },
		Now:    func() time.Time { return fixedNow },
	})
	got := runLines(t, checktest.Run(t, cmd, "-A"))
	want := `kind=edge.cert_expired severity=critical namespace=edge kind_of_object=Secret name=old-cert reason=CertificateExpired message="certificate expired 10d ago; whether anything references this Secret is unknown: pods not read" referenced_by=unknown subject=old.example.com not_after=2026-06-21T00:00:00Z days_left=-10`
	found := false
	for _, l := range got {
		if l == want {
			found = true
		}
	}
	if !found {
		t.Errorf("missing\n  %s\ngot:\n  %s", want, strings.Join(got, "\n  "))
	}
}

// TestEdgesTLSSecretSweepUnderViewRole: Secrets refused — the sweep is
// named as not run, with the grant that fixes it, and the command
// still answers.
func TestEdgesTLSSecretSweepUnderViewRole(t *testing.T) {
	c := sweepFixture(t)
	res := checktest.Run(t, viewRoleCommand(c.objects()...), "-A")
	got := runLines(t, res)
	var record string
	for _, l := range got {
		if strings.HasPrefix(l, "kind=read.unavailable ") && strings.HasSuffix(l, "resource=secrets") {
			record = l
		}
		if strings.Contains(l, "kind=edge.cert_") {
			t.Errorf("a certificate finding without a Secrets List:\n%s", l)
		}
	}
	for _, want := range []string{"forbidden: list secrets", "; grant list on secrets", "the kubernetes.io/tls Secret expiry sweep did not run"} {
		if !strings.Contains(record, want) {
			t.Errorf("secrets read.unavailable record missing %q:\n%s", want, record)
		}
	}
}
