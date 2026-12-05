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
	"slices"
	"strings"
	"testing"

	"github.com/google/jsonschema-go/jsonschema"

	"github.com/go-steer/k8s-lookout/pkg/checks"
)

// TestExplainFieldsServesTheGlossary: the glossary that left the tool
// descriptions (#878) is still one call away, MCP-worded, and narrowable.
func TestExplainFieldsServesTheGlossary(t *testing.T) {
	cs := connect(t, New(testRegistry(t), "test"))

	var explain, spec bool
	for _, tool := range listTools(t, cs) {
		switch tool.Name {
		case ExplainFieldsName:
			explain = true
		case "k8s_fake_spec":
			spec = true
			if strings.Contains(tool.Description, "Fields beyond the shared envelope") ||
				strings.Contains(tool.Description, "the positional argument as received") {
				t.Errorf("k8s_fake_spec description still inlines its glossary:\n%s", tool.Description)
			}
			if !strings.Contains(tool.Description, "Field definitions: k8s_explain_fields tool=k8s_fake_spec.") {
				t.Errorf("k8s_fake_spec description does not point at the explain tool:\n%s", tool.Description)
			}
		}
	}
	if !explain || !spec {
		t.Fatalf("tools/list: explain=%v fake_spec=%v, want both", explain, spec)
	}

	res, err := callTool(t, cs, ExplainFieldsName, map[string]any{"tool": "k8s_fake_spec"})
	if err != nil || res.IsError {
		t.Fatalf("explain k8s_fake_spec: err=%v isError=%v", err, res != nil && res.IsError)
	}
	text, _ := resultText(res)
	want := "target — the positional argument as received\ngrace — the parsed grace value\n"
	if text != want {
		t.Errorf("explain k8s_fake_spec =\n%q\nwant\n%q (CLI flag tokens rendered as MCP property names)", text, want)
	}

	res, err = callTool(t, cs, ExplainFieldsName, map[string]any{"tool": "k8s_fake_spec", "fields": " grace "})
	if err != nil || res.IsError {
		t.Fatalf("explain fields=grace: err=%v isError=%v", err, res != nil && res.IsError)
	}
	if text, _ := resultText(res); text != "grace — the parsed grace value\n" {
		t.Errorf("explain fields=grace = %q", text)
	}
}

// TestExplainFieldsRejectsWhatItCannotExplain: a wrong tool or field is
// a tool error that names what is valid, so the next call can succeed.
func TestExplainFieldsRejectsWhatItCannotExplain(t *testing.T) {
	cs := connect(t, New(testRegistry(t), "test"))
	for _, tc := range []struct {
		args map[string]any
		want []string
	}{
		{map[string]any{"tool": "k8s_nope"}, []string{`unknown tool "k8s_nope"`, "k8s_fake_spec"}},
		{map[string]any{"tool": "k8s_fake_spec", "fields": "grace,bogus"}, []string{"does not emit bogus", "it emits target, grace"}},
	} {
		res, err := callTool(t, cs, ExplainFieldsName, tc.args)
		if err != nil {
			t.Fatalf("%v: transport error %v, want a tool error", tc.args, err)
		}
		text, _ := resultText(res)
		if !res.IsError {
			t.Errorf("%v: IsError=false, text %q", tc.args, text)
		}
		for _, w := range tc.want {
			if !strings.Contains(text, w) {
				t.Errorf("%v: %q does not contain %q", tc.args, text, w)
			}
		}
	}
}

// TestExplainFieldsFollowsTheSelection: the explain tool's enum names
// exactly the served tools that have a glossary, and a selection with no
// glossary at all does not get the tool.
func TestExplainFieldsFollowsTheSelection(t *testing.T) {
	reg := testRegistry(t)
	var withGlossary []string
	for _, c := range Advertised(reg, nil) {
		if len(c.Output) > 0 {
			withGlossary = append(withGlossary, c.MCPName)
		}
	}
	if len(withGlossary) == 0 {
		t.Fatal("test registry has no command with an output glossary")
	}
	tool := explainFieldsTool(glossaryCommands(Advertised(reg, nil)))
	var enum []string
	schema, ok := tool.InputSchema.(*jsonschema.Schema)
	if !ok {
		t.Fatalf("explain tool InputSchema is %T, want *jsonschema.Schema", tool.InputSchema)
	}
	for _, v := range schema.Properties[explainToolProp].Enum {
		enum = append(enum, v.(string))
	}
	if !slices.Equal(enum, withGlossary) {
		t.Errorf("enum = %v, want %v", enum, withGlossary)
	}

	if got := glossaryCommands([]checks.Command{{Name: "bare", MCPName: "k8s_bare"}}); len(got) != 0 {
		t.Errorf("glossaryCommands(no Output) = %v, want none", got)
	}
	if listing := ToolListing(reg, nil); !strings.Contains(listing, ExplainFieldsName) {
		t.Errorf("--list-tools does not count %s:\n%s", ExplainFieldsName, listing)
	}
}
