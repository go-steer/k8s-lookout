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

package emit

import (
	"regexp"
	"strings"
)

// reConfigLine matches one key/value line of a config file: YAML
// (`key: value`, `- key: value`), INI/properties/TOML (`key = value`,
// `key=value`), dotenv (`export KEY=value`) and a JSON member
// (`"key": "value",`). Groups: 1 the lead-in (indent, list dash,
// export, opening quote), 2 the key, 3 the separator (closing quote,
// `:` or `=`, spaces), 4 the value, 5 the trailer (`,` or `;`).
var reConfigLine = regexp.MustCompile(`^(\s*(?:-\s+)?(?:export\s+)?["']?)([A-Za-z_][A-Za-z0-9_.\-]*)(["']?\s*[:=]\s*)(.*?)(\s*[,;]?\s*)$`)

// MaskConfigText masks credential material in a configuration blob —
// a ConfigMap value that is a whole file (app.yaml, server.properties,
// .env, settings.json) — line by line: each `key: value` / `key=value`
// line gets the key-anchored rule an env var or a detail gets (a
// strong credential key such as password redacts any value, a general
// one such as token or secret only a secret-shaped value, so
// secretName: db-credentials survives), and the whole text then runs
// through the value-shape heuristics (MaskString: PEM keys, JWTs,
// vendor tokens, DSN passwords). This closes MaskString's documented
// recall gap for `password: hunter2` prose, which the spec.config_data
// rendering of ConfigMap values would otherwise put on the wire.
//
// A YAML block scalar under a strong credential key (`password: |`)
// has every more-indented line after it redacted. Any other value
// that opens a nested block (`{`, `[`, `|`, `>`) is left to the lines
// that follow it; quotes around a value are kept around the redaction.
func MaskConfigText(s string) string {
	if s == "" {
		return s
	}
	lines := strings.Split(s, "\n")
	block := -1 // indent of a credential key whose block scalar is being redacted
	for i, line := range lines {
		indent := len(line) - len(strings.TrimLeft(line, " \t"))
		if block >= 0 {
			if strings.TrimSpace(line) == "" || indent > block {
				if strings.TrimSpace(line) != "" {
					lines[i] = line[:indent] + Redacted
				}
				continue
			}
			block = -1
		}
		m := reConfigLine.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		key, val := m[2], m[4]
		quote := ""
		if n := len(val); n >= 2 && (val[0] == '"' || val[0] == '\'') && val[n-1] == val[0] {
			quote, val = val[:1], val[1:n-1]
		}
		if val == "" || strings.HasPrefix(val, "[REDACTED") || valueSourceRef(val) {
			continue
		}
		if strings.ContainsAny(val[:1], "|>") && strongCredentialKey(key) {
			block = indent
			continue
		}
		if strings.ContainsAny(val[:1], "{[|>&*") {
			continue
		}
		if strongCredentialKey(key) || (credentialKey(key) && secretShaped(val)) {
			lines[i] = m[1] + key + m[3] + quote + Redacted + quote + m[5]
		}
	}
	return MaskString(strings.Join(lines, "\n"))
}
