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

// Package mounts parses and validates the pod mount annotation.
package mounts

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"strings"

	modelhubv1alpha1 "github.com/scclabs/modelhub/api/v1alpha1"
)

// MaxRequests bounds the size of one annotation.
const MaxRequests = 64

// systemPaths may never be shadowed by a model mount.
var systemPaths = map[string]struct{}{
	"/": {}, "/bin": {}, "/sbin": {}, "/usr": {}, "/etc": {}, "/lib": {}, "/lib64": {},
	"/proc": {}, "/sys": {}, "/dev": {}, "/run": {}, "/var/run": {},
}

// Parse decodes and statically validates the annotation value.
func Parse(raw string) ([]modelhubv1alpha1.MountRequest, error) {
	dec := json.NewDecoder(bytes.NewBufferString(raw))
	dec.DisallowUnknownFields()
	var reqs []modelhubv1alpha1.MountRequest
	if err := dec.Decode(&reqs); err != nil {
		return nil, fmt.Errorf("%s must be a JSON array of mount requests: %w", modelhubv1alpha1.AnnotationMounts, err)
	}
	if len(reqs) == 0 {
		return nil, fmt.Errorf("%s is empty", modelhubv1alpha1.AnnotationMounts)
	}
	if len(reqs) > MaxRequests {
		return nil, fmt.Errorf("%s has %d entries, at most %d are allowed", modelhubv1alpha1.AnnotationMounts, len(reqs), MaxRequests)
	}
	for i := range reqs {
		if err := Validate(&reqs[i]); err != nil {
			return nil, fmt.Errorf("mount %d: %w", i, err)
		}
	}
	return reqs, nil
}

// Validate checks one request and defaults its kind.
func Validate(r *modelhubv1alpha1.MountRequest) error {
	if r.Kind == "" {
		r.Kind = modelhubv1alpha1.MountKindClusterModel
	}
	switch {
	case r.Name != "" && r.Pool != "":
		return errors.New("name and pool are mutually exclusive")
	case r.Name == "" && r.Pool == "":
		return errors.New("one of name or pool is required")
	case r.Pool != "" && r.Version != "":
		return errors.New("version cannot be combined with pool")
	}
	if r.Kind != modelhubv1alpha1.MountKindClusterModel {
		return fmt.Errorf("kind %q is not supported yet; only %s is", r.Kind, modelhubv1alpha1.MountKindClusterModel)
	}
	if r.Version == modelhubv1alpha1.ReservedVersionCurrent {
		return fmt.Errorf("version %q is reserved; pin an explicit version", r.Version)
	}
	return ValidateMountPath(r.MountPath)
}

// ValidateMountPath rejects relative, unclean and system paths.
func ValidateMountPath(p string) error {
	switch {
	case p == "":
		return errors.New("mountPath is required")
	case !strings.HasPrefix(p, "/"):
		return fmt.Errorf("mountPath %q must be absolute", p)
	case path.Clean(p) != p:
		return fmt.Errorf("mountPath %q is not clean", p)
	case strings.ContainsAny(p, "\x00\\:"):
		return fmt.Errorf("mountPath %q contains a forbidden character", p)
	}
	if _, ok := systemPaths[p]; ok {
		return fmt.Errorf("mountPath %q would shadow a system directory", p)
	}
	return nil
}

// Overlap reports whether two clean absolute paths are equal or nested.
func Overlap(a, b string) bool {
	if a == b {
		return true
	}
	if len(a) > len(b) {
		a, b = b, a
	}
	return a == "/" || strings.HasPrefix(b, a+"/")
}
