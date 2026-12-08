// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build unix

package transport

import (
	"math"
	"os"
	"strings"
	"testing"
)

func TestValidateUnixSocketDirInfo_UIDMismatch(t *testing.T) {
	t.Parallel()

	dir, err := os.MkdirTemp("", "sl-uid-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatalf("failed to chmod dir: %v", err)
	}
	info, err := os.Lstat(dir)
	if err != nil {
		t.Fatalf("Lstat failed: %v", err)
	}

	euid := int64(os.Geteuid())
	if err := validateUnixSocketDirInfo(dir, info, euid); err != nil {
		t.Fatalf("validateUnixSocketDirInfo unexpectedly failed for owner UID %d: %v", euid, err)
	}

	for _, invalidUID := range []int64{euid + 1, -1, int64(math.MaxUint32) + 1} {
		err = validateUnixSocketDirInfo(dir, info, invalidUID)
		if err == nil || !strings.Contains(err.Error(), "not owned by current user") {
			t.Errorf("UID %d error mismatch\nGot:  %v\nWant substring: %q", invalidUID, err, "not owned by current user")
		}
	}
}
