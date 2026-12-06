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

package top

// Where a judged limit came from (#899). A container near its limit
// raises "who set that limit?", and the answer is not always the
// manifest: a namespace LimitRange defaults a limit the author never
// wrote, at admission, and the live Pod's spec then holds it as if
// declared. A row above --top-warn therefore carries the container's
// request beside the limit and, when a LimitRange set it,
// limit_source=LimitRange/<name>, from the Pod's
// kubernetes.io/limit-ranger annotation, with the name
// from the scope's LimitRanges (the List the censuses already read).

import (
	"context"

	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/client-go/kubernetes"

	"github.com/go-steer/k8s-lookout/pkg/checks"
	"github.com/go-steer/k8s-lookout/pkg/checks/state"
	"github.com/go-steer/k8s-lookout/pkg/emit"
	"github.com/go-steer/k8s-lookout/pkg/sources/saturation"
)

// withLimitSource appends request= (when set) to a judged row's
// finding, and limit_source= when LimitRanger, not the Pod's manifest,
// set the limit. A LimitRange the index cannot name (the List
// was refused, or the LimitRange is gone) reads as a bare LimitRange.
func withLimitSource(f *emit.Finding, s saturation.ContainerSample, lrs *state.LimitRangeDefaults) {
	if s.Request > 0 {
		f.Details = append(f.Details, emit.Field{Key: "request", Value: fmtValue(s.Resource, s.Request)})
	}
	// Only the abnormal source is said: a row is read in bulk, and a
	// limit the manifest set is what a reader assumes.
	if !s.LimitDefaulted {
		return
	}
	src := "LimitRange"
	if names := lrs.LimitSource(s.Namespace, s.Resource, true, sampleQuantity(s.Resource, s.Limit)); names != "" {
		src = state.LimitRangeRef(names)
	}
	f.Details = append(f.Details, emit.Field{Key: "limit_source", Value: src})
}

// sampleQuantity turns a sample value back into the Quantity a
// LimitRange default is compared with: millicores for cpu, bytes for
// memory.
func sampleQuantity(res string, v float64) resource.Quantity {
	if res == saturation.ResourceCPU {
		return *resource.NewMilliQuantity(int64(v), resource.DecimalSI)
	}
	return *resource.NewQuantity(int64(v), resource.BinarySI)
}

// anyDefaultedAbove reports whether a row that will be judged above
// --top-warn has a LimitRanger-defaulted limit, so naming its source
// needs the LimitRange List.
func anyDefaultedAbove(entries []rated, warn int) bool {
	for _, e := range entries {
		if _, above := judge(e.s.Resource, e.pct, warn); above && e.s.LimitDefaulted {
			return true
		}
	}
	return false
}

// loadLimitRanges reads the scope's LimitRanges when need is set. A
// refused List costs the census annotations and the limit_source
// names, never the rows: it comes back as the read.unavailable record
// to emit, with an empty index. Any other error is fatal.
func loadLimitRanges(ctx context.Context, client kubernetes.Interface, ns string, need bool) (*state.LimitRangeDefaults, int, *emit.Finding, error) {
	empty := &state.LimitRangeDefaults{}
	if !need {
		return empty, 0, nil, nil
	}
	lr, examined, err := state.LoadLimitRanges(ctx, client, ns)
	if r, refused := checks.ForbiddenRefusal(err); refused {
		f := checks.RefusedFinding(r, "the unlimited/unrequested censuses are not qualified by LimitRange defaults, and a defaulted limit reads limit_source=LimitRange without its name")
		return empty, 0, &f, nil
	}
	if err != nil {
		return nil, 0, nil, err
	}
	return lr, examined, nil, nil
}

// judgedRow is containerFinding plus, for a row above --top-warn, the
// request and limit source.
func judgedRow(e rated, severity string, above bool, lrs *state.LimitRangeDefaults) emit.Finding {
	f := containerFinding(e, severity, above)
	if above {
		withLimitSource(&f, e.s, lrs)
	}
	return f
}

// emitGap emits a degradation record when there is one.
func emitGap(out *emit.Writer, f *emit.Finding) error {
	if f == nil {
		return nil
	}
	return out.Emit(*f)
}
