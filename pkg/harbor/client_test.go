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

package harbor_test

import (
	"context"
	"testing"

	"github.com/scclabs/modelhub/pkg/harbor"
	"github.com/scclabs/modelhub/pkg/harbor/harbortest"
)

func TestEnsureProjectRobotsIdempotentAndRotate(t *testing.T) {
	ctx := context.Background()
	srv := harbortest.NewServer()
	defer srv.Close()

	hc, err := harbor.NewHTTPClient(srv.URL(), srv.AdminUser, srv.AdminPass, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := hc.EnsureProject(ctx, "models-e2e", false, nil); err != nil {
		t.Fatal(err)
	}

	pull1, push1, err := hc.EnsureProjectRobots(ctx, "models-e2e", "demo", false)
	if err != nil {
		t.Fatalf("first EnsureProjectRobots failed: %v", err)
	}
	if pull1.Secret == "" || push1.Secret == "" {
		t.Fatalf("expected non-empty initial secrets, got pull=%q push=%q", pull1.Secret, push1.Secret)
	}

	// Second non-rotating reconcile must reuse existing project robots ("robot$<proj>+<name>") without 409 conflict.
	pull2, push2, err := hc.EnsureProjectRobots(ctx, "models-e2e", "demo", false)
	if err != nil {
		t.Fatalf("second EnsureProjectRobots (rotate=false) failed: %v", err)
	}
	if pull2.ID != pull1.ID || push2.ID != push1.ID {
		t.Fatalf("expected existing robots reused, got IDs (%d,%d) vs (%d,%d)", pull2.ID, push2.ID, pull1.ID, push1.ID)
	}

	// Rotating reconcile must delete and recreate both project robots with fresh secrets.
	pull3, push3, err := hc.EnsureProjectRobots(ctx, "models-e2e", "demo", true)
	if err != nil {
		t.Fatalf("third EnsureProjectRobots (rotate=true) failed: %v", err)
	}
	if pull3.ID == pull1.ID || push3.ID == push1.ID {
		t.Fatalf("expected rotated robot IDs to change, still (%d,%d)", pull3.ID, push3.ID)
	}
	if pull3.Secret == "" || push3.Secret == "" || pull3.Secret == pull1.Secret {
		t.Fatalf("expected fresh rotated secrets")
	}
}
