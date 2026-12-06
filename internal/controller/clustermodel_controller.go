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
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	modelhubv1alpha1 "github.com/scclabs/modelhub/api/v1alpha1"
)

// ClusterModelReconciler resolves the pool of a model and summarizes its versions.
type ClusterModelReconciler struct {
	client.Client
	Scheme                  *runtime.Scheme
	MaxConcurrentReconciles int
}

// +kubebuilder:rbac:groups=modelhub.scclabs.dev,resources=clustermodels,verbs=get;list;watch
// +kubebuilder:rbac:groups=modelhub.scclabs.dev,resources=clustermodels/status,verbs=get;update;patch

// BaseModelRefIndex indexes ClusterModels by spec.baseModelRef.name.
const BaseModelRefIndex = "spec.baseModelRef.name"

// PoolLabelIndex indexes managed shadow PVs and PVCs by their pool label.
const PoolLabelIndex = "metadata.labels." + modelhubv1alpha1.LabelPool

// Reconcile updates the status of one ClusterModel.
func (r *ClusterModelReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	m := &modelhubv1alpha1.ClusterModel{}
	if err := r.Get(ctx, req.NamespacedName, m); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	var ready int32
	for i := range m.Spec.Versions {
		if m.Spec.Versions[i].Mountable() {
			ready++
		}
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

	if !modelStatusChanged(&m.Status, m.Generation, ready, poolCond, baseCond, readyCond) {
		return ctrl.Result{}, nil
	}

	orig := m.DeepCopy()
	m.Status.ReadyVersions = ready
	m.Status.ObservedGeneration = m.Generation
	meta.SetStatusCondition(&m.Status.Conditions, poolCond)
	meta.SetStatusCondition(&m.Status.Conditions, baseCond)
	meta.SetStatusCondition(&m.Status.Conditions, readyCond)
	return ctrl.Result{}, r.Status().Patch(ctx, m, client.MergeFrom(orig))
}

func modelStatusChanged(st *modelhubv1alpha1.ClusterModelStatus, gen int64, ready int32, conds ...metav1.Condition) bool {
	if st.ObservedGeneration != gen || st.ReadyVersions != ready || len(st.Conditions) != len(conds) {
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

func (r *ClusterModelReconciler) poolCondition(ctx context.Context, m *modelhubv1alpha1.ClusterModel) (metav1.Condition, error) {
	c := metav1.Condition{Type: modelhubv1alpha1.ModelConditionPoolResolved, ObservedGeneration: m.Generation}
	pool := &modelhubv1alpha1.ClusterModelPool{}
	err := r.Get(ctx, types.NamespacedName{Name: m.Spec.PoolRef}, pool)
	switch {
	case apierrors.IsNotFound(err):
		c.Status, c.Reason = metav1.ConditionFalse, "PoolNotFound"
		c.Message = fmt.Sprintf("ClusterModelPool %q not found", m.Spec.PoolRef)
	case err != nil:
		return c, err
	case pool.EffectivePurpose() != modelhubv1alpha1.PoolPurposePublic:
		c.Status, c.Reason = metav1.ConditionFalse, "PoolNotPublic"
		c.Message = fmt.Sprintf("ClusterModelPool %q has purpose %s", pool.Name, pool.EffectivePurpose())
	case !pool.DeletionTimestamp.IsZero():
		c.Status, c.Reason = metav1.ConditionFalse, "PoolDeleting"
		c.Message = fmt.Sprintf("ClusterModelPool %q is being deleted", pool.Name)
	default:
		c.Status, c.Reason, c.Message = metav1.ConditionTrue, "Resolved", ""
	}
	return c, nil
}

func (r *ClusterModelReconciler) baseModelCondition(ctx context.Context, m *modelhubv1alpha1.ClusterModel) (metav1.Condition, error) {
	c := metav1.Condition{Type: modelhubv1alpha1.ModelConditionBaseModelResolved, ObservedGeneration: m.Generation}
	ref := m.Spec.BaseModelRef
	if m.EffectiveArtifactType() == modelhubv1alpha1.ArtifactTypeFullWeight || ref == nil {
		c.Status, c.Reason, c.Message = metav1.ConditionTrue, "NotApplicable", ""
		return c, nil
	}
	base := &modelhubv1alpha1.ClusterModel{}
	err := r.Get(ctx, types.NamespacedName{Name: ref.Name}, base)
	switch {
	case apierrors.IsNotFound(err):
		c.Status, c.Reason = metav1.ConditionFalse, "BaseModelNotFound"
		c.Message = fmt.Sprintf("base ClusterModel %q not found", ref.Name)
		return c, nil
	case err != nil:
		return c, err
	}
	if base.EffectiveArtifactType() != modelhubv1alpha1.ArtifactTypeFullWeight {
		c.Status, c.Reason = metav1.ConditionFalse, "BaseModelNotFullWeight"
		c.Message = fmt.Sprintf("base ClusterModel %q is a %s, not FullWeight", ref.Name, base.EffectiveArtifactType())
		return c, nil
	}
	v, ok := base.FindVersion(ref.Version)
	switch {
	case !ok:
		c.Status, c.Reason = metav1.ConditionFalse, "BaseVersionNotFound"
		c.Message = fmt.Sprintf("base ClusterModel %q has no version %q", ref.Name, ref.Version)
	case !v.Mountable():
		c.Status, c.Reason = metav1.ConditionFalse, "BaseVersionNotReady"
		c.Message = fmt.Sprintf("base ClusterModel %q version %q is %s", ref.Name, ref.Version, v.State)
	default:
		c.Status, c.Reason, c.Message = metav1.ConditionTrue, "Resolved", ""
	}
	return c, nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *ClusterModelReconciler) SetupWithManager(mgr ctrl.Manager) error {
	byIndex := func(index string) handler.EventHandler {
		return handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
			list := &modelhubv1alpha1.ClusterModelList{}
			if err := mgr.GetClient().List(ctx, list, client.MatchingFields{index: obj.GetName()}); err != nil {
				logf.FromContext(ctx).Error(err, "Failed to list ClusterModels", "index", index)
				return nil
			}
			reqs := make([]reconcile.Request, 0, len(list.Items))
			for i := range list.Items {
				reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{Name: list.Items[i].Name}})
			}
			return reqs
		})
	}
	concurrency := r.MaxConcurrentReconciles
	if concurrency <= 0 {
		concurrency = 4
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&modelhubv1alpha1.ClusterModel{}, builder.WithPredicates(specOrDeletingPredicate())).
		Watches(&modelhubv1alpha1.ClusterModelPool{}, byIndex(PoolRefIndex), builder.WithPredicates(poolRelevantToModelsPredicate())).
		// Adapters and draft models follow the state of their base model.
		Watches(&modelhubv1alpha1.ClusterModel{}, byIndex(BaseModelRefIndex), builder.WithPredicates(specOrDeletingPredicate())).
		WithOptions(ctrlpkg.Options{MaxConcurrentReconciles: concurrency}).
		Named("clustermodel").
		Complete(r)
}

func specOrDeletingPredicate() predicate.Predicate {
	return predicate.Or(
		predicate.GenerationChangedPredicate{},
		predicate.Funcs{
			CreateFunc: func(event.CreateEvent) bool { return true },
			DeleteFunc: func(event.DeleteEvent) bool { return true },
			UpdateFunc: func(e event.UpdateEvent) bool {
				return e.ObjectOld.GetDeletionTimestamp().IsZero() != e.ObjectNew.GetDeletionTimestamp().IsZero()
			},
		},
	)
}

func poolRelevantToModelsPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return true },
		DeleteFunc: func(event.DeleteEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldPool, ok1 := e.ObjectOld.(*modelhubv1alpha1.ClusterModelPool)
			newPool, ok2 := e.ObjectNew.(*modelhubv1alpha1.ClusterModelPool)
			if !ok1 || !ok2 {
				return true
			}
			return oldPool.EffectivePurpose() != newPool.EffectivePurpose() ||
				oldPool.DeletionTimestamp.IsZero() != newPool.DeletionTimestamp.IsZero()
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// FieldIndex describes a controller-runtime field index registration.
type FieldIndex struct {
	Obj     client.Object
	Field   string
	Extract client.IndexerFunc
}

// FieldIndexes returns all field indexes required by modelhub controllers.
func FieldIndexes() []FieldIndex {
	extractPoolLabel := func(obj client.Object) []string {
		if p := obj.GetLabels()[modelhubv1alpha1.LabelPool]; p != "" {
			return []string{p}
		}
		return nil
	}
	return []FieldIndex{
		{
			Obj:   &modelhubv1alpha1.ClusterModel{},
			Field: PoolRefIndex,
			Extract: func(obj client.Object) []string {
				return []string{obj.(*modelhubv1alpha1.ClusterModel).Spec.PoolRef}
			},
		},
		{
			Obj:   &modelhubv1alpha1.ClusterModel{},
			Field: BaseModelRefIndex,
			Extract: func(obj client.Object) []string {
				if ref := obj.(*modelhubv1alpha1.ClusterModel).Spec.BaseModelRef; ref != nil {
					return []string{ref.Name}
				}
				return nil
			},
		},
		{Obj: &corev1.PersistentVolume{}, Field: PoolLabelIndex, Extract: extractPoolLabel},
		{Obj: &corev1.PersistentVolumeClaim{}, Field: PoolLabelIndex, Extract: extractPoolLabel},
	}
}

// IndexFields registers all field indexes required by modelhub controllers.
func IndexFields(ctx context.Context, mgr ctrl.Manager) error {
	for _, idx := range FieldIndexes() {
		if err := mgr.GetFieldIndexer().IndexField(ctx, idx.Obj, idx.Field, idx.Extract); err != nil {
			return err
		}
	}
	return nil
}
