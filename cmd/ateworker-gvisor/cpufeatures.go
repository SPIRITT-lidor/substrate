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
	"github.com/opencontainers/runtime-spec/specs-go"

	"go.ate.dev/substrate/internal/hardware"
)

const cpuFeaturesAnnotation = "dev.gvisor.internal.cpufeatures"

func setPortableCPUFeatures(spec *specs.Spec, arch string) {
	// This gVisor version does not implement FeatureSet.Intersect on ARM64.
	if arch != "amd64" {
		return
	}
	if _, explicit := spec.Annotations[cpuFeaturesAnnotation]; explicit {
		return
	}
	if spec.Annotations == nil {
		spec.Annotations = make(map[string]string)
	}
	spec.Annotations[cpuFeaturesAnnotation] = hardware.PortableCPUFeatureNames
}
