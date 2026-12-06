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
	"path"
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
	if !ok {
		return admission.Allowed("")
	}
	// Never trust pre-populated output annotations on Pod creation; doing so
	// would let a tenant bypass mount validation and read-only enforcement.
	if _, forged := pod.Annotations[modelhubv1alpha1.AnnotationInjected]; forged {
		return admission.Denied(fmt.Sprintf("annotation %s is reserved and cannot be set on pod creation", modelhubv1alpha1.AnnotationInjected))
	}
	if _, forged := pod.Annotations[modelhubv1alpha1.AnnotationResolved]; forged {
		return admission.Denied(fmt.Sprintf("annotation %s is reserved and cannot be set on pod creation", modelhubv1alpha1.AnnotationResolved))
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
	if namespace == "" || m.Excluded.Has(namespace) {
		return nil, nil, deny("namespace %q is excluded from modelhub mounts", namespace)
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
	hasBaseRef := false
	for i := range entries {
		if entries[i].baseRef != nil {
			hasBaseRef = true
			break
		}
	}
	if !hasBaseRef {
		return nil, nil
	}
	mounted := make(map[string]string, len(entries))
	for i := range entries {
		if entries[i].model != "" {
			mounted[entries[i].model] = entries[i].resolved.Version
		}
	}
	var warnings []string
	for i := range entries {
		e := &entries[i]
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
	subPath := cm.SubPath(version)
	if err := mounts.ValidateSubPath(subPath); err != nil {
		return entry{}, nil, deny("ClusterModel %q invalid subPath: %v", cm.Name, err)
	}
	e := entry{
		resolved: modelhubv1alpha1.ResolvedMount{
			Kind: string(modelhubv1alpha1.MountKindClusterModel), Name: cm.Name, Version: version,
			ArtifactType: string(cm.EffectiveArtifactType()), Digest: v.Digest,
			Pool: pool.Name, SubPath: subPath, MountPath: r.MountPath,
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
	slices.SortFunc(out, func(a, b entry) int { return strings.Compare(a.resolved.Pool, b.resolved.Pool) })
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
	models := make(map[string]struct{}, len(entries))
	envs := make(map[string]struct{}, len(entries))
	mountPaths := make([]string, 0, len(entries))
	for i := range entries {
		e := &entries[i]
		if e.model != "" {
			if _, dup := models[e.model]; dup {
				return deny("ClusterModel %q is requested more than once", e.model)
			}
			models[e.model] = struct{}{}
		}
		if _, dup := envs[e.env]; dup {
			return deny("mounts produce the environment variable %s more than once", e.env)
		}
		envs[e.env] = struct{}{}
		if e.resolved.Kind != kindPoolRoot {
			mountPaths = append(mountPaths, e.resolved.MountPath)
		}
	}
	if len(mountPaths) <= 1 {
		return nil
	}
	// Sort with '/' ordered before all other bytes so any ancestor path precedes
	// all of its descendants before any sibling (e.g. /a < /a/b < /a-c).
	slices.SortFunc(mountPaths, cmpMountPath)
	for i := 1; i < len(mountPaths); i++ {
		if mounts.Overlap(mountPaths[i-1], mountPaths[i]) {
			return deny("mountPath %q overlaps %q", mountPaths[i-1], mountPaths[i])
		}
	}
	return nil
}

func cmpMountPath(a, b string) int {
	n := min(len(a), len(b))
	for i := range n {
		ca, cb := a[i], b[i]
		if ca == cb {
			continue
		}
		if ca == '/' {
			return -1
		}
		if cb == '/' {
			return 1
		}
		if ca < cb {
			return -1
		}
		return 1
	}
	return len(a) - len(b)
}

type containerState struct {
	envNames   map[string]struct{}
	cleanPaths []string
}

func injectVolumes(pod *corev1.Pod, entries []entry) (map[string]struct{}, error) {
	volByName := make(map[string]int, len(pod.Spec.Volumes)+len(entries))
	poolVolNames := map[string]struct{}{}
	for i := range pod.Spec.Volumes {
		v := &pod.Spec.Volumes[i]
		volByName[v.Name] = i
		if v.PersistentVolumeClaim != nil && strings.HasPrefix(v.PersistentVolumeClaim.ClaimName, naming.ClaimPrefix) {
			if !v.PersistentVolumeClaim.ReadOnly {
				return nil, fmt.Errorf("volume %q references modelhub claim %q without readOnly=true", v.Name, v.PersistentVolumeClaim.ClaimName)
			}
			poolVolNames[v.Name] = struct{}{}
		}
	}
	for i := range entries {
		e := &entries[i]
		if e.resolved.Kind == kindPoolRoot {
			continue
		}
		name := naming.VolumeName(e.resolved.Pool)
		claim := naming.ClaimName(e.resolved.Pool)
		if idx, exists := volByName[name]; exists {
			v := pod.Spec.Volumes[idx]
			if v.PersistentVolumeClaim == nil || v.PersistentVolumeClaim.ClaimName != claim {
				return nil, fmt.Errorf("pod already has a volume named %q that is not the modelhub claim %q", name, claim)
			}
			pod.Spec.Volumes[idx].PersistentVolumeClaim.ReadOnly = true
			continue
		}
		volByName[name] = len(pod.Spec.Volumes)
		pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{
			Name: name,
			VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
				ClaimName: claim, ReadOnly: true,
			}},
		})
	}
	return poolVolNames, nil
}

func buildContainerStates(pod *corev1.Pod, poolVolNames map[string]struct{}) (map[*corev1.Container]*containerState, error) {
	states := make(map[*corev1.Container]*containerState, len(pod.Spec.Containers)+len(pod.Spec.InitContainers))
	register := func(c *corev1.Container) error {
		st := &containerState{
			envNames:   make(map[string]struct{}, len(c.Env)),
			cleanPaths: make([]string, 0, len(c.VolumeMounts)),
		}
		for _, v := range c.Env {
			st.envNames[v.Name] = struct{}{}
		}
		for _, vm := range c.VolumeMounts {
			if _, isPoolVol := poolVolNames[vm.Name]; isPoolVol && !vm.ReadOnly {
				return fmt.Errorf("container %q mounts modelhub volume %q without readOnly=true", c.Name, vm.Name)
			}
			st.cleanPaths = append(st.cleanPaths, path.Clean(vm.MountPath))
		}
		states[c] = st
		return nil
	}
	for i := range pod.Spec.Containers {
		if err := register(&pod.Spec.Containers[i]); err != nil {
			return nil, err
		}
	}
	for i := range pod.Spec.InitContainers {
		if err := register(&pod.Spec.InitContainers[i]); err != nil {
			return nil, err
		}
	}
	return states, nil
}

// inject mutates the pod in place.
func inject(pod *corev1.Pod, entries []entry) error {
	poolVolNames, err := injectVolumes(pod, entries)
	if err != nil {
		return err
	}
	statesByPtr, err := buildContainerStates(pod, poolVolNames)
	if err != nil {
		return err
	}

	var defaultTargets []*corev1.Container
	targetCache := map[string][]*corev1.Container{}
	for i := range entries {
		e := &entries[i]
		targets, err := resolveTargets(pod, e.containers, &defaultTargets, targetCache)
		if err != nil {
			return err
		}
		volName := naming.VolumeName(e.resolved.Pool)
		for _, c := range targets {
			if err := injectContainerEntry(c, statesByPtr[c], e, volName); err != nil {
				return err
			}
		}
	}

	resolved := make([]modelhubv1alpha1.ResolvedMount, 0, len(entries))
	for i := range entries {
		if entries[i].resolved.Kind != kindPoolRoot {
			resolved = append(resolved, entries[i].resolved)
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

func resolveTargets(
	pod *corev1.Pod,
	names []string,
	defaultTargets *[]*corev1.Container,
	cache map[string][]*corev1.Container,
) ([]*corev1.Container, error) {
	if len(names) == 0 {
		if *defaultTargets == nil {
			ts, err := targetContainers(pod, nil)
			if err != nil {
				return nil, err
			}
			*defaultTargets = ts
		}
		return *defaultTargets, nil
	}
	key := strings.Join(names, "\x00")
	if ts, ok := cache[key]; ok {
		return ts, nil
	}
	ts, err := targetContainers(pod, names)
	if err != nil {
		return nil, err
	}
	cache[key] = ts
	return ts, nil
}

func injectContainerEntry(c *corev1.Container, st *containerState, e *entry, volName string) error {
	if e.resolved.Kind != kindPoolRoot {
		for _, existingPath := range st.cleanPaths {
			if mounts.Overlap(existingPath, e.resolved.MountPath) {
				return fmt.Errorf("container %q already mounts %q, which overlaps %q", c.Name, existingPath, e.resolved.MountPath)
			}
		}
		c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{
			Name:      volName,
			MountPath: e.resolved.MountPath,
			SubPath:   e.resolved.SubPath,
			ReadOnly:  true,
		})
		st.cleanPaths = append(st.cleanPaths, e.resolved.MountPath)
	}
	if _, exists := st.envNames[e.env]; !exists {
		c.Env = append(c.Env, corev1.EnvVar{Name: e.env, Value: e.resolved.MountPath})
		st.envNames[e.env] = struct{}{}
	}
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
