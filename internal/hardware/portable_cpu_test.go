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

package hardware

import (
	"slices"
	"strings"
	"testing"
)

// A snapshot from a host with a feature outside the portable set (the APIC
// timer, the one known amd64 feature the list hides) must restore on a host
// without it.
func TestPortableCPUFeaturesLetSnapshotsMoveAcrossHosts(t *testing.T) {
	newer := []string{"sse4_2", "avx2", "tsc_deadline_timer", "avx_vnni"}
	older := []string{"sse4_2", "avx2", "avx_vnni"}
	got := PortableCPUFeatures("amd64", newer)
	if !slices.Equal(got, older) {
		t.Fatalf("advertised %v, want %v", got, older)
	}
	if len(newer) != 4 || newer[2] != "tsc_deadline_timer" {
		t.Fatal("input mutated")
	}
	snap, err := EncodeCPUFeatures("amd64", got)
	if err != nil {
		t.Fatal(err)
	}
	snapReq, ok := parseFeatureMask(snap)
	if !ok {
		t.Fatalf("bad mask %s", snap)
	}
	worker, err := EncodeCPUFeatures("amd64", PortableCPUFeatures("amd64", older))
	if err != nil {
		t.Fatal(err)
	}
	w, ok := parseFeatureMask(worker)
	if !ok || !snapReq.subsetOf(w) {
		t.Fatalf("snapshot %s does not restore on the older worker %s", snap, worker)
	}
	if got := PortableCPUFeatures("arm64", []string{"aes"}); !slices.Equal(got, []string{"aes"}) {
		t.Fatalf("arm64 changed: %v", got)
	}
}

// Every portable name is one this release's feature table knows, so the mask
// atelet encodes never fails on a name the worker sets.
func TestPortableCPUFeatureNamesAreKnown(t *testing.T) {
	names := strings.Split(PortableCPUFeatureNames, ",")
	if slices.Contains(names, "tsc_deadline_timer") {
		t.Fatal("tsc_deadline_timer must stay hidden")
	}
	if _, err := EncodeCPUFeatures("amd64", names); err != nil {
		t.Fatal(err)
	}
}
