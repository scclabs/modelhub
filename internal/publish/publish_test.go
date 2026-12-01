/*
Copyright 2026 Taizeng Wu.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package publish

import (
	"os"
	"path/filepath"
	"testing"
)

func TestPublishAndSetCurrent(t *testing.T) {
	root := t.TempDir()
	l := Layout{Root: root}
	staged := filepath.Join(root, "staging", "qwen3-8b", "v1")
	if err := os.MkdirAll(staged, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(staged, "part-0"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}

	if err := l.SetCurrent("qwen3-8b", "v1"); err == nil {
		t.Fatal("current must not point at an unpublished version")
	}
	if err := l.Publish("qwen3-8b", "v1"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, "published", "qwen3-8b", "v1", "part-0")); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(staged); !os.IsNotExist(err) {
		t.Fatal("staging directory should be gone")
	}
	if err := os.MkdirAll(staged, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := l.Publish("qwen3-8b", "v1"); err == nil {
		t.Fatal("republishing must fail")
	}

	if err := l.SetCurrent("qwen3-8b", "v1"); err != nil {
		t.Fatal(err)
	}
	target, err := os.Readlink(filepath.Join(root, "published", "qwen3-8b", "current"))
	if err != nil || target != "v1" {
		t.Fatalf("current -> %q, %v", target, err)
	}
}

func TestValidate(t *testing.T) {
	for _, c := range [][2]string{{"../x", "v1"}, {"a", "../v1"}, {"a", "current"}, {"A", "v1"}, {"a", ""}} {
		if Validate(c[0], c[1]) == nil {
			t.Errorf("%v should be invalid", c)
		}
	}
}
