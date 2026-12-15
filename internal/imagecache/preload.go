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
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/google/go-containerregistry/pkg/name"
)

type preloadPin struct {
	Digest  string    `json:"digest"`
	Layers  []string  `json:"layers"`
	Expires time.Time `json:"expires"`
}

// PreloadImage prepares an exact image through the live store and retains its
// layers for ttl. It serializes with eviction until the durable pin is installed;
// the ordinary pull timeout bounds this critical section. No actor is created.
func (s *Store) PreloadImage(ctx context.Context, ref string, ttl time.Duration) error {
	digest, err := name.NewDigest(ref, name.StrictValidation)
	if err != nil || digest.DigestStr() == "" || ttl <= 0 || ttl > time.Hour {
		return fmt.Errorf("preload requires a digest and a TTL in (0, 1h]")
	}
	s.evictMu.Lock()
	defer s.evictMu.Unlock()
	img, err := s.EnsureImage(ctx, ref)
	if err != nil {
		return err
	}
	dir := filepath.Join(s.root, "pins")
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	data, err := json.Marshal(preloadPin{img.Digest.String(), img.LayerDirs, time.Now().Add(ttl)})
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".tmp-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	return os.Rename(f.Name(), filepath.Join(dir, img.Digest.Hex+".json"))
}

// addPreloadRoots preserves multi-arch aliases through their shared layer set,
// as bundle roots do. Malformed pins fail GC closed; expired pins are removed.
func (s *Store) addPreloadRoots(roots *RootSet) error {
	dir := filepath.Join(s.root, "pins")
	entries, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if filepath.Ext(entry.Name()) != ".json" {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		var pin preloadPin
		if err := json.Unmarshal(data, &pin); err != nil {
			return err
		}
		if !pin.Expires.After(time.Now()) {
			if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
				return err
			}
			continue
		}
		addImageRoots(roots, pin.Digest, pin.Layers, "preload", false)
	}
	return nil
}
