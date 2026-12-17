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

package applogs

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// BenchmarkPollCycle is one cycle over 500 workloads, each read
// returning 1000 new lines (2% errors): the CPU and allocation cost per
// line of classification, de-duplication and bucketing. Run with
// -benchmem; ns/op ÷ 500,000 is the per-line cost.
func BenchmarkPollCycle(b *testing.B) {
	h := newHarness(b, Config{QPS: 1000})
	for i := range 500 {
		name := fmt.Sprintf("svc-%03d", i)
		h.deployment("bench", name, t0.Add(-time.Hour), name+"-p")
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		b.StopTimer()
		from := t0.Add(time.Duration(i) * time.Minute)
		for j := range 500 {
			name := fmt.Sprintf("svc-%03d-p", j)
			h.k.streams["bench/"+name+"/app"] = minutes(from, 1, 1000, 20, upstream504)
		}
		*h.clock = from.Add(time.Minute)
		b.StartTimer()
		h.s.pollOnce(context.Background())
	}
}
