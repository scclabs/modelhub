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
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/recorder"

	modelhubv1alpha1 "github.com/scclabs/modelhub/api/v1alpha1"
	"github.com/scclabs/modelhub/internal/projector"
	"github.com/scclabs/modelhub/internal/selection"
)

// PoolRefIndex indexes ClusterModels by spec.poolRef.
const PoolRefIndex = "spec.poolRef"

const maxFailedNamespaces = 20

// ClusterModelPoolReconciler projects pools into namespaces as shadow PV/PVC pairs.
type ClusterModelPoolReconciler struct {
	client.Client
	// APIReader bypasses the label-filtered cache to inspect unmanaged objects.
	APIReader client.Reader
	Scheme    *runtime.Scheme
	Recorder  recorder.EventRecorder
	Excluded  selection.Excluded
}

// +kubebuilder:rbac:groups=modelhub.scclabs.dev,resources=clustermodelpools,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=modelhub.scclabs.dev,resources=clustermodelpools/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=modelhub.scclabs.dev,resources=clustermodelpools/finalizers,verbs=update
// +kubebuilder:rbac:groups=modelhub.scclabs.dev,resources=clustermodels,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=namespaces,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=persistentvolumes,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

// Reconcile converges the shadow volumes of one pool.
func (r *ClusterModelPoolReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	pool := &modelhubv1alpha1.ClusterModelPool{}
	if err := r.Get(ctx, req.NamespacedName, pool); err != nil {
		if apierrors.IsNotFound(err) {
			// The pool is gone; remove anything still labelled with it.
			return ctrl.Result{}, r.cleanupOrphans(ctx, req.Name, nil)
		}
		return ctrl.Result{}, err
	}

	if !pool.DeletionTimestamp.IsZero() {
		return r.reconcileDelete(ctx, pool)
	}

	if !controllerutil.ContainsFinalizer(pool, modelhubv1alpha1.FinalizerPoolProtection) {
		patch := client.MergeFrom(pool.DeepCopy())
		controllerutil.AddFinalizer(pool, modelhubv1alpha1.FinalizerPoolProtection)
		if err := r.Patch(ctx, pool, patch); err != nil {
			return ctrl.Result{}, err
		}
	}

	desired, err := r.desiredNamespaces(ctx, pool)
	if err != nil {
		return ctrl.Result{}, r.setStatus(ctx, pool, statusInput{err: err})
	}

	in := statusInput{}
	for _, ns := range desired {
		bound, err := r.ensureProjection(ctx, pool, ns)
		if err != nil {
			log.Error(err, "Failed to project pool", "namespace", ns)
			r.Recorder.Eventf(pool, nil, corev1.EventTypeWarning, "ProjectionFailed", "Project",
				"namespace %s: %v", ns, err)
			in.failed = append(in.failed, ns)
			continue
		}
		if bound {
			in.projected++
		}
	}

	if err := r.cleanupOrphans(ctx, pool.Name, desired); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, r.setStatus(ctx, pool, in)
}

// desiredNamespaces lists the namespaces the pool must be projected into.
func (r *ClusterModelPoolReconciler) desiredNamespaces(ctx context.Context, pool *modelhubv1alpha1.ClusterModelPool) ([]string, error) {
	nsList := &corev1.NamespaceList{}
	if err := r.List(ctx, nsList); err != nil {
		return nil, err
	}
	var out []string
	for i := range nsList.Items {
		ok, err := selection.Selects(pool, &nsList.Items[i], r.Excluded)
		if err != nil {
			return nil, err
		}
		if ok {
			out = append(out, nsList.Items[i].Name)
		}
	}
	slices.Sort(out)
	return out, nil
}

// ensureProjection creates or repairs the shadow PV and PVC in ns and reports
// whether the claim is bound.
func (r *ClusterModelPoolReconciler) ensureProjection(ctx context.Context, pool *modelhubv1alpha1.ClusterModelPool, ns string) (bool, error) {
	proj := projector.ForPool(pool, ns)
	wantPV := proj.PersistentVolume()
	wantPVC := proj.PersistentVolumeClaim()

	pvc := &corev1.PersistentVolumeClaim{}
	pvcErr := r.Get(ctx, types.NamespacedName{Namespace: ns, Name: wantPVC.Name}, pvc)
	if pvcErr != nil && !apierrors.IsNotFound(pvcErr) {
		return false, pvcErr
	}
	pvcExists := pvcErr == nil

	// PV first: it is pre-bound to the claim by name.
	pv := &corev1.PersistentVolume{}
	if err := r.Get(ctx, types.NamespacedName{Name: wantPV.Name}, pv); err != nil {
		if !apierrors.IsNotFound(err) {
			return false, err
		}
		if err := r.Create(ctx, wantPV); err != nil {
			if apierrors.IsAlreadyExists(err) {
				return false, fmt.Errorf("PersistentVolume %s exists and is not managed by modelhub", wantPV.Name)
			}
			return false, err
		}
	} else if err := r.repairPV(ctx, pv, wantPV, pvc, pvcExists); err != nil {
		return false, err
	}

	if !pvcExists {
		if err := r.Create(ctx, wantPVC); err != nil {
			if apierrors.IsAlreadyExists(err) {
				return false, fmt.Errorf("PersistentVolumeClaim %s/%s exists and is not managed by modelhub", ns, wantPVC.Name)
			}
			return false, err
		}
		return false, nil
	}
	if !pvc.DeletionTimestamp.IsZero() {
		// Still in use by pods; it is recreated once it is gone.
		return false, nil
	}
	if pvc.Spec.VolumeName != wantPV.Name {
		return false, fmt.Errorf("PersistentVolumeClaim %s/%s is bound to %q, expected %q", ns, pvc.Name, pvc.Spec.VolumeName, wantPV.Name)
	}
	if !equality.Semantic.DeepEqual(pvc.Labels, wantPVC.Labels) {
		patch := client.MergeFrom(pvc.DeepCopy())
		pvc.Labels = wantPVC.Labels
		if err := r.Patch(ctx, pvc, patch); err != nil {
			return false, err
		}
	}
	return pvc.Status.Phase == corev1.ClaimBound, nil
}

// repairPV fixes drift on mutable fields and re-arms a Released PV whose
// claim was deleted, so a recreated claim can bind again.
func (r *ClusterModelPoolReconciler) repairPV(ctx context.Context, pv, want *corev1.PersistentVolume,
	pvc *corev1.PersistentVolumeClaim, pvcExists bool) error {
	if pv.Labels[modelhubv1alpha1.LabelManaged] != modelhubv1alpha1.LabelManagedValue {
		return fmt.Errorf("PersistentVolume %s exists and is not managed by modelhub", pv.Name)
	}
	if !equality.Semantic.DeepEqual(pv.Spec.PersistentVolumeSource, want.Spec.PersistentVolumeSource) {
		return fmt.Errorf("PersistentVolume %s has a different source; delete it to let modelhub recreate it", pv.Name)
	}
	if !pv.DeletionTimestamp.IsZero() {
		return fmt.Errorf("PersistentVolume %s is being deleted", pv.Name)
	}

	patch := client.MergeFrom(pv.DeepCopy())
	changed := false
	if !equality.Semantic.DeepEqual(pv.Labels, want.Labels) {
		pv.Labels = want.Labels
		changed = true
	}
	if !slices.Equal(pv.Spec.MountOptions, want.Spec.MountOptions) {
		pv.Spec.MountOptions = want.Spec.MountOptions
		changed = true
	}
	if pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
		pv.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimRetain
		changed = true
	}
	if ref := pv.Spec.ClaimRef; ref == nil || ref.Namespace != want.Spec.ClaimRef.Namespace || ref.Name != want.Spec.ClaimRef.Name {
		pv.Spec.ClaimRef = want.Spec.ClaimRef.DeepCopy()
		changed = true
	} else if ref.UID != "" && (!pvcExists || pvc.UID != ref.UID) {
		// Released: the old claim is gone. Keep namespace/name so no other
		// claim can grab the volume, drop the stale UID so the new one binds.
		pv.Spec.ClaimRef.UID = ""
		pv.Spec.ClaimRef.ResourceVersion = ""
		changed = true
	}
	if !changed {
		return nil
	}
	return r.Patch(ctx, pv, patch)
}

// cleanupOrphans deletes managed claims outside the desired namespaces and
// then the volumes whose claims are gone.
func (r *ClusterModelPoolReconciler) cleanupOrphans(ctx context.Context, pool string, desired []string) error {
	log := logf.FromContext(ctx)
	sel := client.MatchingLabels{
		modelhubv1alpha1.LabelManaged: modelhubv1alpha1.LabelManagedValue,
		modelhubv1alpha1.LabelPool:    pool,
	}

	pvcs := &corev1.PersistentVolumeClaimList{}
	if err := r.List(ctx, pvcs, sel); err != nil {
		return err
	}
	remaining := map[string]bool{}
	for i := range pvcs.Items {
		pvc := &pvcs.Items[i]
		if slices.Contains(desired, pvc.Namespace) {
			continue
		}
		remaining[pvc.Namespace] = true
		if !pvc.DeletionTimestamp.IsZero() {
			continue
		}
		// pvc-protection keeps the claim until no pod uses it.
		if err := r.Delete(ctx, pvc); client.IgnoreNotFound(err) != nil {
			return err
		}
		log.Info("Deleted shadow PersistentVolumeClaim", "namespace", pvc.Namespace, "name", pvc.Name)
	}

	pvs := &corev1.PersistentVolumeList{}
	if err := r.List(ctx, pvs, sel); err != nil {
		return err
	}
	for i := range pvs.Items {
		pv := &pvs.Items[i]
		ns := pv.Labels[modelhubv1alpha1.LabelTargetNS]
		if slices.Contains(desired, ns) || remaining[ns] || !pv.DeletionTimestamp.IsZero() {
			continue
		}
		if err := r.Delete(ctx, pv); client.IgnoreNotFound(err) != nil {
			return err
		}
		log.Info("Deleted shadow PersistentVolume", "name", pv.Name)
	}
	return nil
}

func (r *ClusterModelPoolReconciler) reconcileDelete(ctx context.Context, pool *modelhubv1alpha1.ClusterModelPool) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(pool, modelhubv1alpha1.FinalizerPoolProtection) {
		return ctrl.Result{}, nil
	}

	models := &modelhubv1alpha1.ClusterModelList{}
	if err := r.List(ctx, models, client.MatchingFields{PoolRefIndex: pool.Name}); err != nil {
		return ctrl.Result{}, err
	}
	if n := len(models.Items); n > 0 {
		names := make([]string, 0, n)
		for _, d := range models.Items {
			names = append(names, d.Name)
		}
		slices.Sort(names)
		return ctrl.Result{}, r.patchConditions(ctx, pool, metav1.Condition{
			Type:    modelhubv1alpha1.PoolConditionDeletionBlocked,
			Status:  metav1.ConditionTrue,
			Reason:  "ModelsReferencePool",
			Message: fmt.Sprintf("%d ClusterModel(s) still reference the pool: %v", n, names),
		})
	}

	if err := r.cleanupOrphans(ctx, pool.Name, nil); err != nil {
		return ctrl.Result{}, err
	}
	pvcs := &corev1.PersistentVolumeClaimList{}
	if err := r.List(ctx, pvcs, client.MatchingLabels{modelhubv1alpha1.LabelPool: pool.Name}); err != nil {
		return ctrl.Result{}, err
	}
	if len(pvcs.Items) > 0 {
		// Wait for claims held by running pods; the PVC watch requeues us.
		return ctrl.Result{}, r.patchConditions(ctx, pool, metav1.Condition{
			Type:    modelhubv1alpha1.PoolConditionDeletionBlocked,
			Status:  metav1.ConditionTrue,
			Reason:  "ClaimsInUse",
			Message: fmt.Sprintf("waiting for %d shadow PersistentVolumeClaim(s) to be released", len(pvcs.Items)),
		})
	}

	patch := client.MergeFrom(pool.DeepCopy())
	controllerutil.RemoveFinalizer(pool, modelhubv1alpha1.FinalizerPoolProtection)
	return ctrl.Result{}, r.Patch(ctx, pool, patch)
}

type statusInput struct {
	projected int32
	failed    []string
	err       error
}

func (r *ClusterModelPoolReconciler) setStatus(ctx context.Context, pool *modelhubv1alpha1.ClusterModelPool, in statusInput) error {
	base := pool.DeepCopy()
	pool.Status.ObservedGeneration = pool.Generation
	pool.Status.ProjectedNamespaces = in.projected
	failed := in.failed
	if len(failed) > maxFailedNamespaces {
		failed = failed[:maxFailedNamespaces]
	}
	pool.Status.FailedNamespaces = failed

	ready := metav1.Condition{Type: modelhubv1alpha1.PoolConditionReady, ObservedGeneration: pool.Generation}
	degraded := metav1.Condition{Type: modelhubv1alpha1.PoolConditionDegraded, ObservedGeneration: pool.Generation}
	switch {
	case in.err != nil:
		ready.Status, ready.Reason, ready.Message = metav1.ConditionFalse, "InvalidSpec", in.err.Error()
		degraded.Status, degraded.Reason, degraded.Message = metav1.ConditionTrue, "InvalidSpec", in.err.Error()
	case len(in.failed) > 0:
		msg := fmt.Sprintf("projection failed in %d namespace(s); see events", len(in.failed))
		ready.Status, ready.Reason, ready.Message = metav1.ConditionFalse, "ProjectionFailed", msg
		degraded.Status, degraded.Reason, degraded.Message = metav1.ConditionTrue, "ProjectionFailed", msg
	default:
		ready.Status, ready.Reason, ready.Message = metav1.ConditionTrue, "Projected", "all selected namespaces are projected"
		degraded.Status, degraded.Reason, degraded.Message = metav1.ConditionFalse, "Projected", ""
	}
	meta.SetStatusCondition(&pool.Status.Conditions, ready)
	meta.SetStatusCondition(&pool.Status.Conditions, degraded)
	meta.RemoveStatusCondition(&pool.Status.Conditions, modelhubv1alpha1.PoolConditionDeletionBlocked)
	if equality.Semantic.DeepEqual(base.Status, pool.Status) {
		return in.err
	}
	if err := r.Status().Patch(ctx, pool, client.MergeFrom(base)); err != nil {
		return err
	}
	return in.err
}

func (r *ClusterModelPoolReconciler) patchConditions(ctx context.Context, pool *modelhubv1alpha1.ClusterModelPool, c metav1.Condition) error {
	base := pool.DeepCopy()
	c.ObservedGeneration = pool.Generation
	meta.SetStatusCondition(&pool.Status.Conditions, c)
	if equality.Semantic.DeepEqual(base.Status, pool.Status) {
		return nil
	}
	return r.Status().Patch(ctx, pool, client.MergeFrom(base))
}

// SetupWithManager sets up the controller with the Manager.
func (r *ClusterModelPoolReconciler) SetupWithManager(mgr ctrl.Manager) error {
	allPools := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
		pools := &modelhubv1alpha1.ClusterModelPoolList{}
		if err := mgr.GetClient().List(ctx, pools); err != nil {
			logf.FromContext(ctx).Error(err, "Failed to list ClusterModelPools")
			return nil
		}
		reqs := make([]reconcile.Request, 0, len(pools.Items))
		for _, p := range pools.Items {
			reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{Name: p.Name}})
		}
		return reqs
	})
	byPoolLabel := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
		if p := obj.GetLabels()[modelhubv1alpha1.LabelPool]; p != "" {
			return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: p}}}
		}
		return nil
	})
	byPoolRef := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
		if d, ok := obj.(*modelhubv1alpha1.ClusterModel); ok && d.Spec.PoolRef != "" {
			return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: d.Spec.PoolRef}}}
		}
		return nil
	})
	managed := predicate.NewPredicateFuncs(func(obj client.Object) bool {
		return obj.GetLabels()[modelhubv1alpha1.LabelManaged] == modelhubv1alpha1.LabelManagedValue
	})

	return ctrl.NewControllerManagedBy(mgr).
		For(&modelhubv1alpha1.ClusterModelPool{}).
		Watches(&corev1.Namespace{}, allPools, builder.WithPredicates(namespaceChanged())).
		Watches(&corev1.PersistentVolume{}, byPoolLabel, builder.WithPredicates(managed)).
		Watches(&corev1.PersistentVolumeClaim{}, byPoolLabel, builder.WithPredicates(managed)).
		Watches(&modelhubv1alpha1.ClusterModel{}, byPoolRef).
		Named("clustermodelpool").
		Complete(r)
}

// namespaceChanged only passes namespace events that can change selection.
func namespaceChanged() predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			return !equality.Semantic.DeepEqual(e.ObjectOld.GetLabels(), e.ObjectNew.GetLabels()) ||
				e.ObjectOld.GetDeletionTimestamp().IsZero() != e.ObjectNew.GetDeletionTimestamp().IsZero()
		},
	}
}
