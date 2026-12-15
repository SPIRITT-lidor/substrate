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

import "fmt"

// portableCPUFeatureMask is the original 174-name PortableCPUFeatureNames list
// encoded with gVisor's stable Feature bit indices (32*block + CPUID bit).
// Derived from upstream 890b7cde7^:internal/hardware/cpufeatures_table.go.
// Keep the list and mask aligned: new runsc features remain hidden until both
// cold-start policy and advertisement explicitly include them.
const portableCPUFeatureMask = "30ffddef1cee5008007de3bfff0000000f1a417fffff9ffffbffeffbfffefeffff"

// PortableCPUFeatureMask intersects the runsc host mask with the cold-start
// policy. Unlike clearing just tsc_deadline_timer, this also hides features
// added by newer runsc versions that the worker's original list cannot expose.
// Non-amd64 workers do not set a CPU policy.
func PortableCPUFeatureMask(arch, host string) (string, error) {
	m, ok := parseFeatureMask(host)
	if !ok {
		return "", fmt.Errorf("invalid cpu_features mask %q", host)
	}
	if arch != "amd64" {
		return m.String(), nil
	}
	portable, _ := parseFeatureMask(portableCPUFeatureMask)
	for i := range m {
		m[i] &= portable[i]
	}
	return m.String(), nil
}
