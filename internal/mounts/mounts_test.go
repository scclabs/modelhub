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

package mounts

import (
	"strings"
	"testing"
)

func TestParse(t *testing.T) {
	ok := []string{
		`[{"name":"qwen3-8b","version":"v1","mountPath":"/models/qwen"}]`,
		`[{"pool":"public-main","mountPath":"/models"}]`,
		`[{"pool":"*","mountPath":"/models","containerNames":["dev"]}]`,
		`[{"kind":"ClusterModel","name":"a","mountPath":"/a"}]`,
	}
	for _, raw := range ok {
		if _, err := Parse(raw); err != nil {
			t.Errorf("%s: %v", raw, err)
		}
	}

	bad := map[string]string{
		`{}`: "JSON array",
		`[]`: "empty",
		`[{"name":"a","pool":"p","mountPath":"/a"}]`:          "mutually exclusive",
		`[{"mountPath":"/a"}]`:                                "one of name or pool",
		`[{"pool":"p","version":"v1","mountPath":"/a"}]`:      "version cannot",
		`[{"kind":"Model","name":"a","mountPath":"/a"}]`:      "not supported",
		`[{"name":"a","version":"current","mountPath":"/a"}]`: "reserved",
		`[{"name":"a","mountPath":"/a","extra":1}]`:           "unknown field",
	}
	for raw, want := range bad {
		_, err := Parse(raw)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: want error containing %q, got %v", raw, want, err)
		}
	}
}

func TestValidateMountPath(t *testing.T) {
	for _, p := range []string{"", "data", "/data/", "/a/../b", "/a//b", "/", "/etc", "/proc", "/var/run", `/a\b`, "/a:b"} {
		if ValidateMountPath(p) == nil {
			t.Errorf("%q should be rejected", p)
		}
	}
	for _, p := range []string{"/data", "/models/qwen", "/etc-data", "/home/u/data"} {
		if err := ValidateMountPath(p); err != nil {
			t.Errorf("%q: %v", p, err)
		}
	}
}

func TestOverlap(t *testing.T) {
	cases := []struct {
		a, b string
		want bool
	}{
		{"/a", "/a", true},
		{"/a", "/a/b", true},
		{"/a/b", "/a", true},
		{"/a", "/ab", false},
		{"/data/x", "/data/y", false},
	}
	for _, c := range cases {
		if got := Overlap(c.a, c.b); got != c.want {
			t.Errorf("Overlap(%q,%q)=%v", c.a, c.b, got)
		}
	}
}
