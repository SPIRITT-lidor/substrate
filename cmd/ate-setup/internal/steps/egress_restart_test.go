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

package steps

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"go.ate.dev/substrate/cmd/ate-setup/internal/config"
)

const egressManifests = `apiVersion: v1
kind: ConfigMap
metadata:
  name: atenet-egress
  namespace: ate-system
data:
  envoy.yaml: |
    static_resources: {}
---
apiVersion: v1
kind: Service
metadata:
  name: atenet-egress
  namespace: ate-system
`

// A redeploy that changes nothing must not restart the egress gateway: the
// restart cuts every connection it carries.
func TestConfigMapsChangedOnlyWhenTheirDataDiffers(t *testing.T) {
	live := func(data map[string]string) runtime.Object {
		return &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "atenet-egress", Namespace: "ate-system"}, Data: data}
	}
	for _, tc := range []struct {
		name    string
		objects []runtime.Object
		want    bool
	}{
		{"unchanged", []runtime.Object{live(map[string]string{"envoy.yaml": "static_resources: {}\n"})}, false},
		{"changed value", []runtime.Object{live(map[string]string{"envoy.yaml": "static_resources: {x: 1}\n"})}, true},
		{"extra key", []runtime.Object{live(map[string]string{"envoy.yaml": "static_resources: {}\n", "old": "1"})}, true},
		{"missing", nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := &Env{Cfg: &config.Config{}, Kube: fakeKube(t, tc.objects...)}
			got, err := e.configMapsChanged(context.Background(), []byte(egressManifests))
			if err != nil {
				t.Fatal(err)
			}
			if got != tc.want {
				t.Fatalf("configMapsChanged = %v, want %v", got, tc.want)
			}
		})
	}
}
