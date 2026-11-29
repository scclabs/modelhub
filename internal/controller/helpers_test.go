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

package controller

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	modeldockv1alpha1 "github.com/scclabs/modelhub/api/v1alpha1"
)

func TestResolveHarborProjectAndRepo_WorkspaceLabels(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("add corev1 scheme: %v", err)
	}
	if err := modeldockv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("add modeldock scheme: %v", err)
	}

	const nsLegacy = "ns-legacy"

	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		&corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name: "ns-v2",
				Labels: map[string]string{
					modeldockv1alpha1.LabelWorkspaceName:    "ws-v2",
					modeldockv1alpha1.LabelWorkspaceProject: "legacy-ignored",
				},
			},
		},
		&corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name: nsLegacy,
				Labels: map[string]string{
					modeldockv1alpha1.LabelWorkspaceProject: "legacy-team",
				},
			},
		},
		&corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name: "ns-plain",
			},
		},
	).Build()

	tests := []struct {
		name        string
		repo        *modeldockv1alpha1.ModelRepository
		wantProject string
		wantRepo    string
	}{
		{
			name: "workspace v2 label on ModelRepository takes precedence over legacy label and namespace",
			repo: &modeldockv1alpha1.ModelRepository{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "qwen3",
					Namespace: nsLegacy,
					Labels: map[string]string{
						modeldockv1alpha1.LabelWorkspaceName:    "alpha",
						modeldockv1alpha1.LabelWorkspaceProject: "beta",
					},
				},
			},
			wantProject: "models-alpha",
			wantRepo:    "qwen3",
		},
		{
			name: "workspace v2 label on Namespace takes precedence over legacy label",
			repo: &modeldockv1alpha1.ModelRepository{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "llama3",
					Namespace: "ns-v2",
				},
			},
			wantProject: "models-ws-v2",
			wantRepo:    "llama3",
		},
		{
			name: "legacy workspace.scclabs.dev/project label remains supported",
			repo: &modeldockv1alpha1.ModelRepository{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "mistral",
					Namespace: nsLegacy,
				},
			},
			wantProject: "models-legacy-team",
			wantRepo:    "mistral",
		},
		{
			name: "unlabeled native namespace falls back to namespace name",
			repo: &modeldockv1alpha1.ModelRepository{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "gemma",
					Namespace: "ns-plain",
				},
			},
			wantProject: "models-ns-plain",
			wantRepo:    "gemma",
		},
	}

	ctx := context.Background()
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotProject, gotRepo := ResolveHarborProjectAndRepo(ctx, fakeClient, tc.repo)
			if gotProject != tc.wantProject || gotRepo != tc.wantRepo {
				t.Fatalf("ResolveHarborProjectAndRepo() = (%q, %q), want (%q, %q)",
					gotProject, gotRepo, tc.wantProject, tc.wantRepo)
			}
		})
	}
}
