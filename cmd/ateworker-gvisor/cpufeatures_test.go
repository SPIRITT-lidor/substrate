//go:build linux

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

package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/opencontainers/runtime-spec/specs-go"
	"go.ate.dev/substrate/internal/ocispec"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
)

func TestCPUFeaturesPreserveArchitectureAndExplicitPolicy(t *testing.T) {
	for _, tc := range []struct {
		name, arch  string
		annotations map[string]string
	}{
		{"arm64", "arm64", nil},
		{"explicit", "amd64", map[string]string{cpuFeaturesAnnotation: "fpu,sse,sse2"}},
		{"explicit-empty", "amd64", map[string]string{cpuFeaturesAnnotation: ""}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := &specs.Spec{Annotations: tc.annotations}
			before, present := spec.Annotations[cpuFeaturesAnnotation]
			setPortableCPUFeatures(spec, tc.arch)
			after, nowPresent := spec.Annotations[cpuFeaturesAnnotation]
			if before != after || present != nowPresent {
				t.Fatalf("explicit/architecture policy changed: %v", spec.Annotations)
			}
		})
	}
}

// writeSpec builds a fresh spec for every create and restore. Only the cold
// start (RunWorkload) asks for the portable baseline; a restore's spec carries
// no CPU policy, because the checkpoint holds the sandbox's feature set.
func TestWriteSpecChoosesCPUFeaturesOnlyForColdStart(t *testing.T) {
	for _, cold := range []bool{false, true} {
		t.Run(map[bool]string{false: "restore", true: "cold-start"}[cold], func(t *testing.T) {
			root := t.TempDir()
			actorDirs := &ateworkerpb.ActorDirs{RootDir: root, OciBundleDir: filepath.Join(root, "bundles")}
			r := &runsc{
				actorUID:            "uid-a",
				actorDirs:           actorDirs,
				containers:          []*ateworkerpb.Container{{Name: "function", ContainerSpec: &ateworkerpb.ContainerSpec{Args: []string{"/fn"}}}},
				portableCPUFeatures: cold,
			}
			for _, name := range []string{ocispec.SandboxID, "function"} {
				bundle := ociBundlePath(actorDirs, name)
				if err := os.MkdirAll(bundle, 0o700); err != nil {
					t.Fatal(err)
				}
				if err := r.writeSpec(name); err != nil {
					t.Fatal(err)
				}
				raw, err := os.ReadFile(filepath.Join(bundle, "config.json"))
				if err != nil {
					t.Fatal(err)
				}
				var got specs.Spec
				if err := json.Unmarshal(raw, &got); err != nil {
					t.Fatal(err)
				}
				value, present := got.Annotations[cpuFeaturesAnnotation]
				if present != (cold && runtime.GOARCH == "amd64") {
					t.Fatalf("%s: unexpected CPU policy present=%v cold=%v", name, present, cold)
				}
				if got.Annotations["io.kubernetes.cri.container-name"] != name {
					t.Fatalf("%s: gVisor shaping lost", name)
				}
				if !present {
					continue
				}
				features := strings.Split(value, ",")
				if slices.Contains(features, "tsc_deadline_timer") {
					t.Fatal("nonportable feature exposed")
				}
				for _, required := range []string{"fpu", "sse2", "avx2", "xsave"} {
					if !slices.Contains(features, required) {
						t.Fatalf("lost %s", required)
					}
				}
				seen := map[string]bool{}
				for _, f := range features {
					if f == "" || seen[f] {
						t.Fatalf("empty or duplicate feature %q", f)
					}
					seen[f] = true
				}
			}
		})
	}
}
