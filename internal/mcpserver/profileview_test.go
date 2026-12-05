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

package mcpserver

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/go-steer/k8s-lookout/pkg/checks"
)

// viewRegistry is the fake positional command joined to the triage
// profile with a view that hides two of its flags and rewords its
// summary (#884).
func viewRegistry(t *testing.T) *checks.Registry {
	t.Helper()
	c := fakeSpecCommand()
	c.MCPProfiles = []string{"triage"}
	c.MCPProfileViews = map[string]checks.MCPProfileView{
		"triage": {Hide: []string{"grace", "tail"}, Summary: "The triage wording of the fake command."},
	}
	reg := checks.NewRegistry()
	reg.Register(c)
	return reg
}

func toolNamed(t *testing.T, tools []*mcp.Tool, name string) *mcp.Tool {
	t.Helper()
	for _, tool := range tools {
		if tool.Name == name {
			return tool
		}
	}
	t.Fatalf("tool %s not advertised", name)
	return nil
}

func schemaOf(t *testing.T, tool *mcp.Tool) map[string]any {
	t.Helper()
	raw, err := json.Marshal(tool.InputSchema)
	if err != nil {
		t.Fatal(err)
	}
	var s map[string]any
	if err := json.Unmarshal(raw, &s); err != nil {
		t.Fatal(err)
	}
	return s
}

func propsOf(t *testing.T, tool *mcp.Tool) map[string]any {
	t.Helper()
	props, _ := schemaOf(t, tool)["properties"].(map[string]any)
	return props
}

// The profile's view leaves the hidden parameters out of the schema
// and leads with its own summary; the full surface keeps both.
func TestProfileViewHidesParametersFromTheSchema(t *testing.T) {
	reg := viewRegistry(t)
	triage := toolNamed(t, listTools(t, connect(t, New(reg, "test", WithViews(ResolveViews("triage", ""))))), "k8s_fake_spec")
	full := toolNamed(t, listTools(t, connect(t, New(reg, "test"))), "k8s_fake_spec")

	for _, p := range []string{"grace", "tail"} {
		if _, ok := propsOf(t, triage)[p]; ok {
			t.Errorf("triage view still advertises %q", p)
		}
		if _, ok := propsOf(t, full)[p]; !ok {
			t.Errorf("full surface lost %q", p)
		}
	}
	for _, p := range []string{"container", "diff", "target", "namespace"} {
		if _, ok := propsOf(t, triage)[p]; !ok {
			t.Errorf("triage view hid %q, which it does not declare", p)
		}
	}
	if !strings.HasPrefix(triage.Description, "The triage wording of the fake command.") {
		t.Errorf("triage description does not lead with the view's summary:\n%s", triage.Description)
	}
	if !strings.HasPrefix(full.Description, "Synthetic positional command") {
		t.Errorf("full description lost the declared summary:\n%s", full.Description)
	}
	// A strict client validates arguments against the schema. Without
	// additionalProperties:false it lets a hidden parameter through,
	// which is what keeps hidden-but-accepted working end to end.
	if ap, ok := schemaOf(t, triage)["additionalProperties"]; ok && ap == false {
		t.Error("the tool schema sets additionalProperties:false, so a strict client would refuse a hidden parameter")
	}

	// No profile, the full surface, a profile the tool is not in, and
	// the tool named on its own all present it in full.
	for _, sel := range [][2]string{{"", ""}, {checks.ProfileFull, ""}, {"triage", "all"}, {"audit", ""}, {"audit", "k8s_fake_spec"}} {
		tool := toolNamed(t, listTools(t, connect(t, New(reg, "test", WithViews(ResolveViews(sel[0], sel[1]))))), "k8s_fake_spec")
		if _, ok := propsOf(t, tool)["grace"]; !ok {
			t.Errorf("--profile=%q --tools=%q applied the triage view", sel[0], sel[1])
		}
	}
}

// A tool in two selected profiles shows a parameter unless both hide
// it: --profile=triage --tools=audit serves the audit job too, and the
// parameter triage hides may be the one audit is for.
func TestProfileViewsAgreeBeforeHiding(t *testing.T) {
	c := fakeSpecCommand()
	c.MCPProfiles = []string{"triage", "audit"}
	c.MCPProfileViews = map[string]checks.MCPProfileView{
		"triage": {Hide: []string{"grace", "tail"}, Summary: "Triage wording."},
		"audit":  {Hide: []string{"tail"}},
	}
	reg := checks.NewRegistry()
	reg.Register(c)

	both := toolNamed(t, listTools(t, connect(t, New(reg, "test", WithViews(ResolveViews("triage", "audit"))))), "k8s_fake_spec")
	if _, ok := propsOf(t, both)["grace"]; !ok {
		t.Error("grace is hidden although the audit profile, also selected, shows it")
	}
	if _, ok := propsOf(t, both)["tail"]; ok {
		t.Error("tail is shown although every selected profile hides it")
	}
	if !strings.HasPrefix(both.Description, "Synthetic positional command") {
		t.Errorf("the profiles disagree on the summary, so the declared one leads; got:\n%s", both.Description)
	}

	triage := toolNamed(t, listTools(t, connect(t, New(reg, "test", WithViews(ResolveViews("triage", "-k8s_other"))))), "k8s_fake_spec")
	if _, ok := propsOf(t, triage)["grace"]; ok {
		t.Error("a removal token counted as a selected profile")
	}
}

func TestResolveViews(t *testing.T) {
	for _, tc := range []struct {
		profile, tools string
		want           Views
	}{
		{"", "", nil},
		{"triage", "", Views{"triage"}},
		{"triage", "audit,k8s_resource_top", Views{"triage", "audit"}},
		{"triage", "-audit", Views{"triage"}},
		{"triage", "triage", Views{"triage"}},
		{"triage", "all,-k8s_scan", nil},
		{"full", "", nil},
		{"", "k8s_scan", nil},
	} {
		if got := ResolveViews(tc.profile, tc.tools); !slices.Equal(got, tc.want) {
			t.Errorf("ResolveViews(%q, %q) = %v, want %v", tc.profile, tc.tools, got, tc.want)
		}
	}
}

// The compatibility half of #884: a triage client that passes a
// hidden parameter is served exactly as before, and a bad value is
// refused with the same error as on the full surface — not "unknown
// argument".
func TestProfileViewStillAcceptsHiddenParameters(t *testing.T) {
	reg := viewRegistry(t)
	triage := connect(t, New(reg, "test", WithViews(Views{"triage"})))
	full := connect(t, New(reg, "test"))

	args := map[string]any{"target": "Pod/prod/api", "grace": "90s", "tail": 7}
	for name, cs := range map[string]*mcp.ClientSession{"triage": triage, "full": full} {
		res, err := callTool(t, cs, "k8s_fake_spec", args)
		if err != nil {
			t.Fatalf("%s: a hidden parameter was refused: %v", name, err)
		}
		if res.IsError {
			t.Fatalf("%s: tool error: %s", name, text(t, res))
		}
		if got := text(t, res); !strings.Contains(got, "grace=1m30s") {
			t.Errorf("%s: the hidden parameter did not reach the command:\n%s", name, got)
		}
	}

	bad := map[string]any{"target": "Pod/prod/api", "grace": "soon"}
	_, triageErr := callTool(t, triage, "k8s_fake_spec", bad)
	_, fullErr := callTool(t, full, "k8s_fake_spec", bad)
	if triageErr == nil || fullErr == nil {
		t.Fatalf("an invalid hidden value was accepted: triage=%v full=%v", triageErr, fullErr)
	}
	if triageErr.Error() != fullErr.Error() {
		t.Errorf("a hidden parameter is validated differently under the view:\ntriage: %v\nfull:   %v", triageErr, fullErr)
	}
	if strings.Contains(triageErr.Error(), "unknown argument") {
		t.Errorf("a hidden parameter is reported as unknown: %v", triageErr)
	}

	// A wrong name is still refused, and the list of accepted names it
	// prints does not advertise the hidden ones again.
	_, err := callTool(t, triage, "k8s_fake_spec", map[string]any{"target": "Pod/prod/api", "graze": "1s"})
	if err == nil || !strings.Contains(err.Error(), `unknown argument "graze"`) {
		t.Fatalf("a misspelled argument was not refused as unknown: %v", err)
	}
	if strings.Contains(err.Error(), "grace") || strings.Contains(err.Error(), "tail") {
		t.Errorf("the unknown-argument error re-advertises a hidden parameter: %v", err)
	}
}

// --list-tools and `mcp --help` measure the schema the profile serves,
// not the full one.
func TestProfileViewIsWhatTheListingMeasures(t *testing.T) {
	reg := viewRegistry(t)
	sel := map[string]bool{"k8s_fake_spec": true}
	if triage, full := SchemaBytes(reg, sel, Views{"triage"}), SchemaBytes(reg, sel, nil); triage >= full {
		t.Errorf("triage view measures %d bytes, full %d: the hidden parameters were counted", triage, full)
	}
	listing := ToolListingFor(reg, sel, ServerFlags{}, false, Views{"triage"})
	if !strings.Contains(listing, "k8s_fake_spec") {
		t.Fatalf("listing lost the tool:\n%s", listing)
	}
	if got, want := listing, ToolListingFor(reg, sel, ServerFlags{}, false, nil); got == want {
		t.Errorf("the listing ignores the profile view:\n%s", got)
	}
}
