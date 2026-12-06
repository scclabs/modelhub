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

package v1alpha1

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	modelhubv1alpha1 "github.com/scclabs/modelhub/api/v1alpha1"
)

// SetupClusterModelWebhookWithManager registers the model validator.
func SetupClusterModelWebhookWithManager(mgr ctrl.Manager) error {
	return ctrl.NewWebhookManagedBy(mgr, &modelhubv1alpha1.ClusterModel{}).
		WithValidator(&ClusterModelValidator{Client: mgr.GetClient()}).
		Complete()
}

// +kubebuilder:webhook:path=/validate-modelhub-scclabs-dev-v1alpha1-clustermodel,mutating=false,failurePolicy=fail,sideEffects=None,groups=modelhub.scclabs.dev,resources=clustermodels,verbs=create;update,versions=v1alpha1,name=vclustermodel-v1alpha1.modelhub.scclabs.dev,admissionReviewVersions=v1

// ClusterModelValidator checks pool references and version transitions.
type ClusterModelValidator struct {
	Client client.Reader
}

// ValidateCreate implements admission.Validator.
func (v *ClusterModelValidator) ValidateCreate(ctx context.Context, obj *modelhubv1alpha1.ClusterModel) (admission.Warnings, error) {
	if err := v.validatePool(ctx, obj); err != nil {
		return nil, err
	}
	return v.validateBaseModel(ctx, obj)
}

// ValidateUpdate implements admission.Validator.
func (v *ClusterModelValidator) ValidateUpdate(_ context.Context, oldObj, newObj *modelhubv1alpha1.ClusterModel) (admission.Warnings, error) {
	if !newObj.DeletionTimestamp.IsZero() {
		return nil, nil
	}
	for i := range oldObj.Spec.Versions {
		old := &oldObj.Spec.Versions[i]
		if !old.Mountable() {
			continue
		}
		cur, ok := newObj.FindVersion(old.Version)
		if !ok {
			if old.State == modelhubv1alpha1.VersionStateReady {
				return nil, fmt.Errorf("version %q is Ready and cannot be removed; set it to Deprecated first", old.Version)
			}
			continue
		}
		if cur.State == modelhubv1alpha1.VersionStatePreparing {
			return nil, fmt.Errorf("version %q is %s and cannot go back to Preparing; published versions are immutable", old.Version, old.State)
		}
		if old.Digest != "" && cur.Digest != old.Digest {
			return nil, fmt.Errorf("version %q digest cannot change once published", old.Version)
		}
		if old.UnsafeSerialization && !cur.UnsafeSerialization {
			return nil, fmt.Errorf("version %q unsafeSerialization cannot be cleared once published", old.Version)
		}
	}
	return nil, nil
}

// ValidateDelete implements admission.Validator.
func (v *ClusterModelValidator) ValidateDelete(_ context.Context, _ *modelhubv1alpha1.ClusterModel) (admission.Warnings, error) {
	return nil, nil
}

// validateBaseModel checks that an adapter or draft model points at an
// existing FullWeight model version.
func (v *ClusterModelValidator) validateBaseModel(ctx context.Context, m *modelhubv1alpha1.ClusterModel) (admission.Warnings, error) {
	ref := m.Spec.BaseModelRef
	if ref == nil || m.EffectiveArtifactType() == modelhubv1alpha1.ArtifactTypeFullWeight {
		return nil, nil
	}
	if ref.Name == m.Name {
		return nil, fmt.Errorf("spec.baseModelRef: a model cannot be its own base")
	}
	base := &modelhubv1alpha1.ClusterModel{}
	if err := v.Client.Get(ctx, types.NamespacedName{Name: ref.Name}, base); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, fmt.Errorf("spec.baseModelRef: ClusterModel %q not found", ref.Name)
		}
		return nil, err
	}
	if base.EffectiveArtifactType() != modelhubv1alpha1.ArtifactTypeFullWeight {
		return nil, fmt.Errorf("spec.baseModelRef: ClusterModel %q is a %s, not FullWeight", ref.Name, base.EffectiveArtifactType())
	}
	bv, ok := base.FindVersion(ref.Version)
	if !ok {
		return nil, fmt.Errorf("spec.baseModelRef: ClusterModel %q has no version %q", ref.Name, ref.Version)
	}
	if !bv.Mountable() {
		return admission.Warnings{fmt.Sprintf("base ClusterModel %q version %q is %s", ref.Name, ref.Version, bv.State)}, nil
	}
	return nil, nil
}

func (v *ClusterModelValidator) validatePool(ctx context.Context, d *modelhubv1alpha1.ClusterModel) error {
	pool := &modelhubv1alpha1.ClusterModelPool{}
	if err := v.Client.Get(ctx, types.NamespacedName{Name: d.Spec.PoolRef}, pool); err != nil {
		if apierrors.IsNotFound(err) {
			return fmt.Errorf("spec.poolRef: ClusterModelPool %q not found", d.Spec.PoolRef)
		}
		return err
	}
	if pool.EffectivePurpose() != modelhubv1alpha1.PoolPurposePublic {
		return fmt.Errorf("spec.poolRef: ClusterModelPool %q is not a Public pool", d.Spec.PoolRef)
	}
	if !pool.DeletionTimestamp.IsZero() {
		return fmt.Errorf("spec.poolRef: ClusterModelPool %q is being deleted", d.Spec.PoolRef)
	}
	return nil
}
