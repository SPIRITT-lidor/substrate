// Copyright 2026 The Agent Substrate Authors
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

package workerstats

import "golang.org/x/sys/unix"

// statfsBytes reports the used and total bytes of the file system at path as
// df(1) does: blocks less free blocks, and blocks, in fragment-size units.
func statfsBytes(path string) (used, capacity uint64, err error) {
	var st unix.Statfs_t
	if err := unix.Statfs(path, &st); err != nil {
		return 0, 0, err
	}
	return statfsUsage(st.Blocks, st.Bfree, uint64(st.Frsize), uint64(st.Bsize))
}
