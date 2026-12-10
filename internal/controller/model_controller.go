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
	"encoding/json"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlpkg "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	modelhubv1alpha1 "github.com/scclabs/modelhub/api/v1alpha1"
	"github.com/scclabs/modelhub/internal/metrics"
)

// ModelReconciler resolves the TenantManaged pool and base model of a namespaced Model.
type ModelReconciler struct {
	client.Client
	Scheme                  *runtime.Scheme
	MaxConcurrentReconciles int
}

// +kubebuilder:rbac:groups=modelhub.scclabs.dev,resources=models,verbs=get;list;watch
// +kubebuilder:rbac:groups=modelhub.scclabs.dev,resources=models/status,verbs=get;update;patch

// Reconcile updates the status of one namespaced Model.
func (r *ModelReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	m := &modelhubv1alpha1.Model{}
	if err := r.Get(ctx, req.NamespacedName, m); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	var ready int32
	stateCounts := map[modelhubv1alpha1.ModelVersionState]int{
		modelhubv1alpha1.VersionStatePreparing:  0,
		modelhubv1alpha1.VersionStateReady:      0,
		modelhubv1alpha1.VersionStateDeprecated: 0,
	}
	for i := range m.Spec.Versions {
		st := m.Spec.Versions[i].State
		if st == "" {
			st = modelhubv1alpha1.VersionStatePreparing
		}
		stateCounts[st]++
		if m.Spec.Versions[i].Mountable() {
			ready++
		}
	}
	metricName := m.Namespace + "/" + m.Name
	for st, cnt := range stateCounts {
		metrics.ModelVersions.WithLabelValues(string(modelhubv1alpha1.MountKindModel), metricName, m.Spec.PoolRef, string(st)).Set(float64(cnt))
	}

	usage, err := computeVersionUsage(ctx, r.Client, m.Namespace, modelhubv1alpha1.MountKindModel, m.Name, m.Spec.Versions)
	if err != nil {
		return ctrl.Result{}, err
	}
	for i := range usage {
		metrics.ModelActivePods.WithLabelValues(string(modelhubv1alpha1.MountKindModel), metricName, usage[i].Version).Set(float64(usage[i].ActivePods))
	}

	poolCond, err := r.poolCondition(ctx, m)
	if err != nil {
		return ctrl.Result{}, err
	}
	baseCond, err := r.baseModelCondition(ctx, m)
	if err != nil {
		return ctrl.Result{}, err
	}

	readyCond := metav1.Condition{Type: modelhubv1alpha1.ModelConditionReady, ObservedGeneration: m.Generation}
	switch {
	case poolCond.Status != metav1.ConditionTrue:
		readyCond.Status, readyCond.Reason, readyCond.Message = metav1.ConditionFalse, poolCond.Reason, poolCond.Message
	case baseCond.Status != metav1.ConditionTrue:
		readyCond.Status, readyCond.Reason, readyCond.Message = metav1.ConditionFalse, baseCond.Reason, baseCond.Message
	case ready == 0:
		readyCond.Status, readyCond.Reason, readyCond.Message = metav1.ConditionFalse, "NoReadyVersion", "no version is Ready or Deprecated"
	default:
		readyCond.Status, readyCond.Reason = metav1.ConditionTrue, "Ready"
		readyCond.Message = fmt.Sprintf("%d mountable version(s)", ready)
	}

	if !namespacedModelStatusChanged(&m.Status, m.Generation, ready, usage, poolCond, baseCond, readyCond) {
		return ctrl.Result{}, nil
	}

	orig := m.DeepCopy()
	m.Status.ReadyVersions = ready
	m.Status.ObservedGeneration = m.Generation
	m.Status.VersionUsage = usage
	meta.SetStatusCondition(&m.Status.Conditions, poolCond)
	meta.SetStatusCondition(&m.Status.Conditions, baseCond)
	meta.SetStatusCondition(&m.Status.Conditions, readyCond)
	return ctrl.Result{}, r.Status().Patch(ctx, m, client.MergeFrom(orig))
}

func namespacedModelStatusChanged(st *modelhubv1alpha1.ModelStatus, gen int64, ready int32, usage []modelhubv1alpha1.VersionUsage, conds ...metav1.Condition) bool {
	if st.ObservedGeneration != gen || st.ReadyVersions != ready || !versionUsageEqual(st.VersionUsage, usage) || len(st.Conditions) != len(conds) {
		return true
	}
	for i := range conds {
		cur := meta.FindStatusCondition(st.Conditions, conds[i].Type)
		if cur == nil || cur.Status != conds[i].Status || cur.Reason != conds[i].Reason ||
			cur.Message != conds[i].Message || cur.ObservedGeneration != conds[i].ObservedGeneration {
			return true
		}
	}
	return false
}

func (r *ModelReconciler) poolCondition(ctx context.Context, m *modelhubv1alpha1.Model) (metav1.Condition, error) {
	c := metav1.Condition{Type: modelhubv1alpha1.ModelConditionPoolResolved, ObservedGeneration: m.Generation}
	pool := &modelhubv1alpha1.ClusterModelPool{}
	err := r.Get(ctx, types.NamespacedName{Name: m.Spec.PoolRef}, pool)
	switch {
	case apierrors.IsNotFound(err):
		c.Status, c.Reason = metav1.ConditionFalse, reasonPoolNotFound
		c.Message = fmt.Sprintf("ClusterModelPool %q not found", m.Spec.PoolRef)
	case err != nil:
		return c, err
	case pool.EffectivePurpose() != modelhubv1alpha1.PoolPurposeTenantManaged:
		c.Status, c.Reason = metav1.ConditionFalse, "PoolNotTenantManaged"
		c.Message = fmt.Sprintf("ClusterModelPool %q has purpose %s, expected TenantManaged", pool.Name, pool.EffectivePurpose())
	case !pool.DeletionTimestamp.IsZero():
		c.Status, c.Reason = metav1.ConditionFalse, "PoolDeleting"
		c.Message = fmt.Sprintf("ClusterModelPool %q is being deleted", pool.Name)
	default:
		c.Status, c.Reason, c.Message = metav1.ConditionTrue, reasonResolved, ""
	}
	return c, nil
}

func (r *ModelReconciler) baseModelCondition(ctx context.Context, m *modelhubv1alpha1.Model) (metav1.Condition, error) {
	c := metav1.Condition{Type: modelhubv1alpha1.ModelConditionBaseModelResolved, ObservedGeneration: m.Generation}
	ref := m.Spec.BaseModelRef
	if m.EffectiveArtifactType() == modelhubv1alpha1.ArtifactTypeFullWeight || ref == nil {
		c.Status, c.Reason, c.Message = metav1.ConditionTrue, "NotApplicable", ""
		return c, nil
	}
	if ref.EffectiveKind() == modelhubv1alpha1.MountKindModel {
		base := &modelhubv1alpha1.Model{}
		err := r.Get(ctx, types.NamespacedName{Namespace: m.Namespace, Name: ref.Name}, base)
		switch {
		case apierrors.IsNotFound(err):
			c.Status, c.Reason = metav1.ConditionFalse, reasonBaseModelNotFound
			c.Message = fmt.Sprintf("base Model %q not found in namespace %q", ref.Name, m.Namespace)
			return c, nil
		case err != nil:
			return c, err
		}
		if base.EffectiveArtifactType() != modelhubv1alpha1.ArtifactTypeFullWeight {
			c.Status, c.Reason = metav1.ConditionFalse, reasonBaseModelNotFullWeight
			c.Message = fmt.Sprintf("base Model %q is a %s, not FullWeight", ref.Name, base.EffectiveArtifactType())
			return c, nil
		}
		v, ok := base.FindVersion(ref.Version)
		switch {
		case !ok:
			c.Status, c.Reason = metav1.ConditionFalse, reasonBaseVersionNotFound
			c.Message = fmt.Sprintf("base Model %q has no version %q", ref.Name, ref.Version)
		case !v.Mountable():
			c.Status, c.Reason = metav1.ConditionFalse, reasonBaseVersionNotReady
			c.Message = fmt.Sprintf("base Model %q version %q is %s", ref.Name, ref.Version, v.State)
		default:
			c.Status, c.Reason, c.Message = metav1.ConditionTrue, reasonResolved, ""
		}
		return c, nil
	}

	base := &modelhubv1alpha1.ClusterModel{}
	err := r.Get(ctx, types.NamespacedName{Name: ref.Name}, base)
	switch {
	case apierrors.IsNotFound(err):
		c.Status, c.Reason = metav1.ConditionFalse, reasonBaseModelNotFound
		c.Message = fmt.Sprintf("base ClusterModel %q not found", ref.Name)
		return c, nil
	case err != nil:
		return c, err
	}
	if base.EffectiveArtifactType() != modelhubv1alpha1.ArtifactTypeFullWeight {
		c.Status, c.Reason = metav1.ConditionFalse, reasonBaseModelNotFullWeight
		c.Message = fmt.Sprintf("base ClusterModel %q is a %s, not FullWeight", ref.Name, base.EffectiveArtifactType())
		return c, nil
	}
	v, ok := base.FindVersion(ref.Version)
	switch {
	case !ok:
		c.Status, c.Reason = metav1.ConditionFalse, reasonBaseVersionNotFound
		c.Message = fmt.Sprintf("base ClusterModel %q has no version %q", ref.Name, ref.Version)
	case !v.Mountable():
		c.Status, c.Reason = metav1.ConditionFalse, reasonBaseVersionNotReady
		c.Message = fmt.Sprintf("base ClusterModel %q version %q is %s", ref.Name, ref.Version, v.State)
	default:
		c.Status, c.Reason, c.Message = metav1.ConditionTrue, reasonResolved, ""
	}
	return c, nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *ModelReconciler) SetupWithManager(mgr ctrl.Manager) error {
	byIndex := func(index string) handler.EventHandler {
		return handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
			list := &modelhubv1alpha1.ModelList{}
			if err := mgr.GetClient().List(ctx, list, client.MatchingFields{index: obj.GetName()}); err != nil {
				logf.FromContext(ctx).Error(err, "Failed to list Models", "index", index)
				return nil
			}
			reqs := make([]reconcile.Request, 0, len(list.Items))
			for i := range list.Items {
				reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{
					Namespace: list.Items[i].Namespace,
					Name:      list.Items[i].Name,
				}})
			}
			return reqs
		})
	}
	byMountedPod := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
		pod, ok := obj.(*corev1.Pod)
		if !ok {
			return nil
		}
		raw := pod.Annotations[modelhubv1alpha1.AnnotationResolved]
		if raw == "" {
			return nil
		}
		var resolved []modelhubv1alpha1.ResolvedMount
		if err := json.Unmarshal([]byte(raw), &resolved); err != nil {
			return nil
		}
		seen := map[string]struct{}{}
		var reqs []reconcile.Request
		for i := range resolved {
			rm := &resolved[i]
			if rm.Kind == string(modelhubv1alpha1.MountKindModel) && rm.Name != "" {
				if _, dup := seen[rm.Name]; !dup {
					seen[rm.Name] = struct{}{}
					reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{
						Namespace: pod.Namespace,
						Name:      rm.Name,
					}})
				}
			}
		}
		return reqs
	})
	concurrency := r.MaxConcurrentReconciles
	if concurrency <= 0 {
		concurrency = 4
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&modelhubv1alpha1.Model{}, builder.WithPredicates(specOrDeletingPredicate())).
		Watches(&modelhubv1alpha1.ClusterModelPool{}, byIndex(PoolRefIndex), builder.WithPredicates(poolRelevantToModelsPredicate())).
		Watches(&modelhubv1alpha1.ClusterModel{}, byIndex(BaseModelRefIndex), builder.WithPredicates(specOrDeletingPredicate())).
		Watches(&modelhubv1alpha1.Model{}, byIndex(BaseModelRefIndex), builder.WithPredicates(specOrDeletingPredicate())).
		Watches(&corev1.Pod{}, byMountedPod).
		WithOptions(ctrlpkg.Options{MaxConcurrentReconciles: concurrency}).
		Named("model").
		Complete(r)
}
