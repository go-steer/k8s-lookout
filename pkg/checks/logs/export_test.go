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

package logs

import (
	"strings"
	"testing"
	"time"
)

func TestClassifyLine(t *testing.T) {
	ts := "2026-12-17T10:00:01.5Z "
	for _, tc := range []struct {
		raw          string
		error, probe bool
	}{
		{ts + `{"level":"error","msg":"upstream returned 504"}`, true, false},
		{ts + `E1217 10:00:01.000000 1 main.go:12] dial failed`, true, false},
		{ts + `FATAL cannot open database`, true, false},
		{ts + `level=warn msg="slow request"`, false, false},
		{ts + `INFO served /api/items in 12ms`, false, false},
		{ts + `GET /healthz 200`, false, true},
		{ts + `pods is forbidden: User "system:serviceaccount:shop:web" cannot list resource "pods" in API group "" in the namespace "shop"`, true, false},
		{ts + `GET /error-page 200`, false, false},
	} {
		li := ClassifyLine(tc.raw)
		if li.Error != tc.error || li.Probe != tc.probe {
			t.Errorf("%q: error=%v probe=%v, want %v/%v", tc.raw, li.Error, li.Probe, tc.error, tc.probe)
		}
		if want, _ := time.Parse(time.RFC3339Nano, strings.TrimSpace(ts)); !li.Time.Equal(want) {
			t.Errorf("%q: time %v, want %v", tc.raw, li.Time, want)
		}
		if strings.HasPrefix(li.Text, "2026-") {
			t.Errorf("%q: kubelet timestamp not stripped: %q", tc.raw, li.Text)
		}
	}
	if li := ClassifyLine("no timestamp ERROR here"); !li.Time.IsZero() || !li.Error {
		t.Errorf("untimestamped line: %+v", li)
	}
}

func TestMaskTemplate(t *testing.T) {
	got := MaskTemplate(`ERROR request 4f9c2a1e7b3d id=1234 from 10.0.0.7:8080 took 1.5s`, 200)
	for _, gone := range []string{"4f9c2a1e7b3d", "1234", "10.0.0.7", "1.5s"} {
		if strings.Contains(got, gone) {
			t.Errorf("template %q still carries %q", got, gone)
		}
	}
	if !strings.HasPrefix(got, "ERROR request <*> id=<*>") {
		t.Errorf("template %q lost its shape", got)
	}
	json := MaskTemplate(`{"level":"error","msg":"upstream pricing-db returned 504 after 3012ms","request_id":"4f9c2a1e7b3d","peer":"10.0.0.7:8080"}`, 400)
	if want := `{"level":"error","msg":"upstream pricing-db returned <*> after <*>","request_id":"<*>","peer":"<*>"}`; json != want {
		t.Errorf("JSON template = %s, want %s", json, want)
	}
	// One error shape, not one template per user: prefixed ids mask,
	// a one-digit path segment does not.
	if got, want := MaskTemplate(`ERROR GET /v1/wishlist/u067311 failed`, 200), `ERROR GET /v1/wishlist/<*> failed`; got != want {
		t.Errorf("path id template = %s, want %s", got, want)
	}
	if got := MaskTemplate(strings.Repeat("é", 100), 21); len(got) > 24 || !strings.HasSuffix(got, "...") {
		t.Errorf("cut %q: want at most 21 bytes plus the ellipsis, on a rune boundary", got)
	}
}
