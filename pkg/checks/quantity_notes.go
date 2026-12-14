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

package checks

import (
	"fmt"
	"sort"
	"strings"

	"k8s.io/apimachinery/pkg/api/resource"
)

// quantityNotes reads a container's requests and limits for the
// quantities that parse but almost certainly do not mean what their
// author meant, and says what the kubelet will actually enforce:
//
//   - memory with the milli suffix: `512m` is 0.512 bytes, not 512
//     MiB (the author meant 512Mi or 512M);
//   - memory with no suffix below 1 MiB: `512` is 512 bytes;
//   - cpu with no suffix at 64 cores or more: `500` is 500 cores, so
//     the pod never schedules (the author meant 500m).
//
// A model reading `limits=memory=512m` takes the unit it expects;
// stating the arithmetic is the one thing a renderer can add that the
// raw field does not say (ho3-memory-units). Sorted, comma-joined;
// empty when every quantity is ordinary.
func quantityNotes(res map[string]any) string {
	var notes []string
	for _, side := range []string{"requests", "limits"} {
		for name, v := range subMap(res, side) {
			s, ok := v.(string)
			if !ok {
				continue
			}
			if n := quantityNote(name, s); n != "" {
				notes = append(notes, side+"."+name+"="+s+" "+n)
			}
		}
	}
	sort.Strings(notes)
	return strings.Join(notes, ",")
}

func quantityNote(name, s string) string {
	q, err := resource.ParseQuantity(s)
	if err != nil {
		return ""
	}
	plain := strings.TrimLeft(s, "+-0123456789.") == ""
	switch name {
	case "memory", "ephemeral-storage":
		if strings.HasSuffix(s, "m") {
			return fmt.Sprintf("is %s bytes (m = milli; MiB is Mi)", trimFloat(float64(q.MilliValue())/1000))
		}
		if plain && q.Value() < 1<<20 {
			return fmt.Sprintf("is %d bytes (no unit; MiB is Mi)", q.Value())
		}
	case "cpu":
		if plain && q.Value() >= 64 {
			return fmt.Sprintf("is %d cores (no unit; millicores are m)", q.Value())
		}
	}
	return ""
}

func trimFloat(f float64) string {
	s := fmt.Sprintf("%.3f", f)
	s = strings.TrimRight(strings.TrimRight(s, "0"), ".")
	if s == "" {
		return "0"
	}
	return s
}
