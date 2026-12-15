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

package imagecache

import (
	"archive/tar"
	"context"
	"encoding/json"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestPreloadSurvivesRestartAndEvictionUntilExpiry(t *testing.T) {
	registry, host := newTestRegistry(t)
	image := pushImage(t, host+"/test/app:latest", v1.Config{}, layerFromEntries(t, []tarEntry{
		{name: "app", typeflag: tar.TypeReg, mode: 0644, body: "application"},
	}))
	digest, err := image.Digest()
	if err != nil {
		t.Fatal(err)
	}
	ref := host + "/test/app@" + digest.String()
	store := newTestStore(t)
	if err := store.PreloadImage(context.Background(), ref, time.Minute); err != nil {
		t.Fatal(err)
	}
	registry.Close()
	restarted, err := New(store.root)
	if err != nil {
		t.Fatal(err)
	}
	backdateStore(t, restarted, time.Hour)
	stats, err := restarted.EvictUnused(context.Background(), math.MaxInt64, false)
	if err != nil || stats.EvictedImages != 0 {
		t.Fatalf("pin lost: %+v %v", stats, err)
	}
	if _, err := restarted.EnsureImage(context.Background(), ref); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(store.root, "pins", digest.Hex+".json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var pin preloadPin
	if err := json.Unmarshal(data, &pin); err != nil {
		t.Fatal(err)
	}
	pin.Expires = time.Now().Add(-time.Second)
	data, err = json.Marshal(pin)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	backdateStore(t, restarted, time.Hour)
	stats, err = restarted.EvictUnused(context.Background(), math.MaxInt64, false)
	if err != nil || stats.EvictedImages != 1 {
		t.Fatalf("expired pin retained: %+v %v", stats, err)
	}
}

func TestPreloadRejectsMutableReference(t *testing.T) {
	if err := newTestStore(t).PreloadImage(context.Background(), "example.com/app:latest", time.Minute); err == nil {
		t.Fatal("mutable image accepted")
	}
}
