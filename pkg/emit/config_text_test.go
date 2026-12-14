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

import "testing"

func TestMaskConfigText(t *testing.T) {
	cases := []struct {
		name, in, want string
	}{
		{"yaml strong key", "db:\n  host: pg.data\n  password: hunter2\n", "db:\n  host: pg.data\n  password: [REDACTED]\n"},
		{"yaml list item", "- user: app\n- password: 'hunter2'", "- user: app\n- password: '[REDACTED]'"},
		{"properties", "server.port=8080\ndb.password = s3cret!", "server.port=8080\ndb.password = [REDACTED]"},
		{"dotenv", "export API_KEY=abc\nLOG_LEVEL=debug", "export API_KEY=[REDACTED]\nLOG_LEVEL=debug"},
		{"json member", "{\n  \"listen\": \"127.0.0.1:8080\",\n  \"client_secret\": \"abc\",\n}", "{\n  \"listen\": \"127.0.0.1:8080\",\n  \"client_secret\": \"[REDACTED]\",\n}"},
		{"reference survives", "secretName: db-credentials\ntokenPath: /var/run/token", "secretName: db-credentials\ntokenPath: /var/run/token"},
		{"general key secret-shaped value", "token: 9f8e7d6c5b4a39281706f5e4d3c2b1a0", "token: [REDACTED]"},
		{"block scalar", "password: |\n  line-one\n  line-two\nport: 5432", "password: |\n  [REDACTED]\n  [REDACTED]\nport: 5432"},
		{"plain config untouched", "bind: 127.0.0.1\nport: 8080\nworkers: 4", "bind: 127.0.0.1\nport: 8080\nworkers: 4"},
		{"dsn password", "url: postgres://app:hunter2@pg:5432/db", "url: postgres://app:[REDACTED]@pg:5432/db"},
		{"not a config line", "just some prose", "just some prose"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := MaskConfigText(tc.in); got != tc.want {
				t.Errorf("MaskConfigText(%q)\n got %q\nwant %q", tc.in, got, tc.want)
			}
		})
	}
}
