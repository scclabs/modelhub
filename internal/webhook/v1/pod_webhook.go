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

// Package v1 contains the Pod mutating webhook that injects model mounts.
package v1

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	modelhubv1alpha1 "github.com/scclabs/modelhub/api/v1alpha1"
	"github.com/scclabs/modelhub/internal/mounts"
	"github.com/scclabs/modelhub/internal/naming"
	"github.com/scclabs/modelhub/internal/selection"
)

// PodMutatorPath is where the pod webhook is served.
const PodMutatorPath = "/mutate--v1-pod"

// kindPoolRoot marks the pseudo entry that only carries MODELHUB_MODELS_DIR
// for a "*" pool mount; it is never recorded in the resolved annotation.
const kindPoolRoot = "PoolRoot"

var podlog = logf.Log.WithName("pod-mutator")

// SetupPodWebhookWithManager registers the pod mutator.
func SetupPodWebhookWithManager(mgr ctrl.Manager, excluded selection.Excluded) error {
	mgr.GetWebhookServer().Register(PodMutatorPath, &webhook.Admission{Handler: &PodMutator{
		Client:   mgr.GetClient(),
		Decoder:  admission.NewDecoder(mgr.GetScheme()),
		Excluded: excluded,
	}})
	return nil
}

// +kubebuilder:webhook:path=/mutate--v1-pod,mutating=true,failurePolicy=fail,sideEffects=None,groups="",resources=pods,verbs=create,versions=v1,name=pod-mutator.modelhub.scclabs.dev,admissionReviewVersions=v1,reinvocationPolicy=Never

// PodMutator injects model volumes, mounts and env into annotated pods.
// It never creates objects: a pod whose shadow claim is not there yet stays
// Pending until the controller projects the pool.
type PodMutator struct {
	Client   client.Reader
	Decoder  admission.Decoder
	Excluded selection.Excluded
}

// entry is one resolved volumeMount.
type entry struct {
	resolved   modelhubv1alpha1.ResolvedMount
	env        string
	model      string
	baseRef    *modelhubv1alpha1.ModelReference
	containers []string
}

// Handle implements admission.Handler.
func (m *PodMutator) Handle(ctx context.Context, req admission.Request) admission.Response {
	pod := &corev1.Pod{}
	if err := m.Decoder.Decode(req, pod); err != nil {
		return admission.Errored(http.StatusBadRequest, err)
	}
	raw, ok := pod.Annotations[modelhubv1alpha1.AnnotationMounts]
	if !ok || pod.Annotations[modelhubv1alpha1.AnnotationInjected] == "true" {
		return admission.Allowed("")
	}

	entries, warnings, err := m.resolve(ctx, req.Namespace, raw)
	if err != nil {
		if apierrors.IsNotFound(err) || isDenial(err) {
			return admission.Denied(err.Error())
		}
		podlog.Error(err, "Failed to resolve model mounts", "namespace", req.Namespace)
		return admission.Errored(http.StatusInternalServerError, err)
	}
	if err := inject(pod, entries); err != nil {
		return admission.Denied(err.Error())
	}

	out, err := json.Marshal(pod)
	if err != nil {
		return admission.Errored(http.StatusInternalServerError, err)
	}
	resp := admission.PatchResponseFromRaw(req.Object.Raw, out)
	resp.Warnings = warnings
	return resp
}

type denial struct{ msg string }

func (d denial) Error() string { return d.msg }

func deny(format string, args ...any) error { return denial{fmt.Sprintf(format, args...)} }

func isDenial(err error) bool {
	_, ok := err.(denial)
	return ok
}

// resolve turns the annotation into concrete mounts.
func (m *PodMutator) resolve(ctx context.Context, namespace, raw string) ([]entry, []string, error) {
	reqs, err := mounts.Parse(raw)
	if err != nil {
		return nil, nil, deny("%v", err)
	}
	ns := &corev1.Namespace{}
	if err := m.Client.Get(ctx, types.NamespacedName{Name: namespace}, ns); err != nil {
		return nil, nil, err
	}

	var (
		entries  []entry
		warnings []string
	)
	for _, r := range reqs {
		switch {
		case r.Name != "":
			e, warns, err := m.resolveModel(ctx, ns, r)
			if err != nil {
				return nil, nil, err
			}
			warnings = append(warnings, warns...)
			entries = append(entries, e)
		case r.Pool == modelhubv1alpha1.PoolWildcard:
			es, err := m.resolveAllPools(ctx, ns, r)
			if err != nil {
				return nil, nil, err
			}
			entries = append(entries, es...)
		default:
			pool, err := m.usablePool(ctx, ns, r.Pool)
			if err != nil {
				return nil, nil, err
			}
			entries = append(entries, entry{
				resolved:   modelhubv1alpha1.ResolvedMount{Kind: "Pool", Pool: pool.Name, MountPath: r.MountPath},
				env:        naming.PoolEnv(pool.Name),
				containers: r.ContainerNames,
			})
		}
	}
	if err := checkConflicts(entries); err != nil {
		return nil, nil, err
	}
	baseWarnings, err := checkBaseModels(entries)
	if err != nil {
		return nil, nil, err
	}
	return entries, append(warnings, baseWarnings...), nil
}

// checkBaseModels makes sure a LoRA adapter or draft model mounted next to
// its base model gets exactly the base version it was built for, so a
// serving pod never loads an incompatible pair.
func checkBaseModels(entries []entry) ([]string, error) {
	mounted := map[string]string{}
	for _, e := range entries {
		if e.model != "" {
			mounted[e.model] = e.resolved.Version
		}
	}
	var warnings []string
	for _, e := range entries {
		if e.baseRef == nil {
			continue
		}
		got, ok := mounted[e.baseRef.Name]
		switch {
		case !ok:
			warnings = append(warnings, fmt.Sprintf(
				"ClusterModel %q is a %s for %s/%s, which is not mounted by this pod",
				e.model, e.resolved.ArtifactType, e.baseRef.Name, e.baseRef.Version))
		case got != e.baseRef.Version:
			return nil, deny("ClusterModel %q requires base model %s version %q, but version %q is mounted",
				e.model, e.baseRef.Name, e.baseRef.Version, got)
		}
	}
	return warnings, nil
}

func (m *PodMutator) resolveModel(ctx context.Context, ns *corev1.Namespace, r modelhubv1alpha1.MountRequest) (entry, []string, error) {
	cm := &modelhubv1alpha1.ClusterModel{}
	if err := m.Client.Get(ctx, types.NamespacedName{Name: r.Name}, cm); err != nil {
		if apierrors.IsNotFound(err) {
			return entry{}, nil, deny("ClusterModel %q not found", r.Name)
		}
		return entry{}, nil, err
	}
	version := r.Version
	if version == "" {
		version = cm.Spec.DefaultVersion
	}
	if version == "" {
		return entry{}, nil, deny("ClusterModel %q has no defaultVersion; set version explicitly", r.Name)
	}
	v, ok := cm.FindVersion(version)
	if !ok {
		return entry{}, nil, deny("ClusterModel %q has no version %q", r.Name, version)
	}
	if !v.Mountable() {
		return entry{}, nil, deny("ClusterModel %q version %q is %s and cannot be mounted yet", r.Name, version, v.State)
	}
	pool, err := m.usablePool(ctx, ns, cm.Spec.PoolRef)
	if err != nil {
		return entry{}, nil, err
	}
	var warns []string
	if v.State == modelhubv1alpha1.VersionStateDeprecated {
		warns = append(warns, fmt.Sprintf("ClusterModel %q version %q is deprecated", r.Name, version))
	}
	if v.UnsafeSerialization {
		warns = append(warns, fmt.Sprintf("ClusterModel %q version %q contains pickle weights that can execute code when loaded", r.Name, version))
	}
	e := entry{
		resolved: modelhubv1alpha1.ResolvedMount{
			Kind: string(modelhubv1alpha1.MountKindClusterModel), Name: cm.Name, Version: version,
			ArtifactType: string(cm.EffectiveArtifactType()), Digest: v.Digest,
			Pool: pool.Name, SubPath: cm.SubPath(version), MountPath: r.MountPath,
		},
		env:        naming.ModelEnv(cm.Name),
		model:      cm.Name,
		containers: r.ContainerNames,
	}
	if cm.EffectiveArtifactType() != modelhubv1alpha1.ArtifactTypeFullWeight {
		e.baseRef = cm.Spec.BaseModelRef
	}
	return e, warns, nil
}

func (m *PodMutator) resolveAllPools(ctx context.Context, ns *corev1.Namespace, r modelhubv1alpha1.MountRequest) ([]entry, error) {
	pools := &modelhubv1alpha1.ClusterModelPoolList{}
	if err := m.Client.List(ctx, pools); err != nil {
		return nil, err
	}
	slices.SortFunc(pools.Items, func(a, b modelhubv1alpha1.ClusterModelPool) int { return strings.Compare(a.Name, b.Name) })
	var out []entry
	for i := range pools.Items {
		p := &pools.Items[i]
		if !p.DeletionTimestamp.IsZero() {
			continue
		}
		ok, err := selection.Selects(p, ns, m.Excluded)
		if err != nil || !ok {
			continue
		}
		mp := r.MountPath + "/" + p.Name
		out = append(out, entry{
			resolved:   modelhubv1alpha1.ResolvedMount{Kind: "Pool", Pool: p.Name, MountPath: mp},
			env:        naming.PoolEnv(p.Name),
			containers: r.ContainerNames,
		})
	}
	if len(out) == 0 {
		return nil, deny("no ClusterModelPool is available in namespace %q", ns.Name)
	}
	// The parent directory is exported once for discovery.
	out = append(out, entry{
		resolved:   modelhubv1alpha1.ResolvedMount{Kind: kindPoolRoot, MountPath: r.MountPath},
		env:        naming.ModelsRootEnv,
		containers: r.ContainerNames,
	})
	return out, nil
}

// usablePool returns the pool if pods in ns may mount it.
func (m *PodMutator) usablePool(ctx context.Context, ns *corev1.Namespace, name string) (*modelhubv1alpha1.ClusterModelPool, error) {
	pool := &modelhubv1alpha1.ClusterModelPool{}
	if err := m.Client.Get(ctx, types.NamespacedName{Name: name}, pool); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, deny("ClusterModelPool %q not found", name)
		}
		return nil, err
	}
	if pool.EffectivePurpose() != modelhubv1alpha1.PoolPurposePublic {
		return nil, deny("ClusterModelPool %q is not a public pool", name)
	}
	if !pool.DeletionTimestamp.IsZero() {
		return nil, deny("ClusterModelPool %q is being deleted", name)
	}
	ok, err := selection.Selects(pool, ns, m.Excluded)
	if err != nil {
		return nil, deny("ClusterModelPool %q: %v", name, err)
	}
	if !ok {
		return nil, deny("ClusterModelPool %q is not available in namespace %q (namespace does not match its namespaceSelector)", name, ns.Name)
	}
	return pool, nil
}

// checkConflicts rejects duplicate models, env names and overlapping paths.
func checkConflicts(entries []entry) error {
	models := map[string]bool{}
	envs := map[string]bool{}
	for i, e := range entries {
		if e.model != "" {
			if models[e.model] {
				return deny("ClusterModel %q is requested more than once", e.model)
			}
			models[e.model] = true
		}
		if envs[e.env] {
			return deny("mounts produce the environment variable %s more than once", e.env)
		}
		envs[e.env] = true
		if e.resolved.Kind == kindPoolRoot {
			// Not a mount: only an environment variable for the parent directory.
			continue
		}
		for _, o := range entries[i+1:] {
			if o.resolved.Kind != kindPoolRoot && mounts.Overlap(e.resolved.MountPath, o.resolved.MountPath) {
				return deny("mountPath %q overlaps %q", e.resolved.MountPath, o.resolved.MountPath)
			}
		}
	}
	return nil
}

// inject mutates the pod in place.
func inject(pod *corev1.Pod, entries []entry) error {
	// Volumes: one per pool.
	for _, e := range entries {
		if e.resolved.Kind == kindPoolRoot {
			continue
		}
		name := naming.VolumeName(e.resolved.Pool)
		claim := naming.ClaimName(e.resolved.Pool)
		idx := slices.IndexFunc(pod.Spec.Volumes, func(v corev1.Volume) bool { return v.Name == name })
		if idx >= 0 {
			v := pod.Spec.Volumes[idx]
			if v.PersistentVolumeClaim == nil || v.PersistentVolumeClaim.ClaimName != claim {
				return fmt.Errorf("pod already has a volume named %q that is not the modelhub claim %q", name, claim)
			}
			pod.Spec.Volumes[idx].PersistentVolumeClaim.ReadOnly = true
			continue
		}
		pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{
			Name: name,
			VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
				ClaimName: claim, ReadOnly: true,
			}},
		})
	}

	for _, e := range entries {
		targets, err := targetContainers(pod, e.containers)
		if err != nil {
			return err
		}
		for _, c := range targets {
			if e.resolved.Kind != kindPoolRoot {
				for _, vm := range c.VolumeMounts {
					if mounts.Overlap(vm.MountPath, e.resolved.MountPath) {
						return fmt.Errorf("container %q already mounts %q, which overlaps %q", c.Name, vm.MountPath, e.resolved.MountPath)
					}
				}
				c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{
					Name:      naming.VolumeName(e.resolved.Pool),
					MountPath: e.resolved.MountPath,
					SubPath:   e.resolved.SubPath,
					ReadOnly:  true,
				})
			}
			if !slices.ContainsFunc(c.Env, func(v corev1.EnvVar) bool { return v.Name == e.env }) {
				c.Env = append(c.Env, corev1.EnvVar{Name: e.env, Value: e.resolved.MountPath})
			}
		}
	}

	resolved := make([]modelhubv1alpha1.ResolvedMount, 0, len(entries))
	for _, e := range entries {
		if e.resolved.Kind != kindPoolRoot {
			resolved = append(resolved, e.resolved)
		}
	}
	data, err := json.Marshal(resolved)
	if err != nil {
		return err
	}
	if pod.Annotations == nil {
		pod.Annotations = map[string]string{}
	}
	pod.Annotations[modelhubv1alpha1.AnnotationInjected] = "true"
	pod.Annotations[modelhubv1alpha1.AnnotationResolved] = string(data)
	return nil
}

// targetContainers returns pointers to the containers to inject.
func targetContainers(pod *corev1.Pod, names []string) ([]*corev1.Container, error) {
	var out []*corev1.Container
	if len(names) == 0 {
		for i := range pod.Spec.Containers {
			out = append(out, &pod.Spec.Containers[i])
		}
		return out, nil
	}
	for _, n := range names {
		found := false
		for i := range pod.Spec.Containers {
			if pod.Spec.Containers[i].Name == n {
				out = append(out, &pod.Spec.Containers[i])
				found = true
			}
		}
		for i := range pod.Spec.InitContainers {
			if pod.Spec.InitContainers[i].Name == n {
				out = append(out, &pod.Spec.InitContainers[i])
				found = true
			}
		}
		if !found {
			return nil, fmt.Errorf("containerNames: container %q not found", n)
		}
	}
	return out, nil
}
