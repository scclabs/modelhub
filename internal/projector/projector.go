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

// Package projector builds shadow PersistentVolumes and claims. It is pure:
// callers decide where the data lives, projector only renders the objects.
package projector

import (
	"maps"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	modelhubv1alpha1 "github.com/scclabs/modelhub/api/v1alpha1"
	"github.com/scclabs/modelhub/internal/naming"
)

// Projection is a backend path made visible in one namespace.
type Projection struct {
	PVName           string
	ClaimName        string
	Namespace        string
	Capacity         resource.Quantity
	StorageClassName string
	MountOptions     []string
	Source           corev1.PersistentVolumeSource
	Labels           map[string]string
	OwnerReferences  []metav1.OwnerReference
}

// ForPool renders the projection of a pool into namespace.
func ForPool(pool *modelhubv1alpha1.ClusterModelPool, namespace string) Projection {
	p := Projection{
		PVName:           naming.PVName(pool.Name, namespace),
		ClaimName:        naming.ClaimName(pool.Name),
		Namespace:        namespace,
		Capacity:         pool.Spec.Capacity,
		StorageClassName: pool.EffectiveStorageClassName(),
		MountOptions:     MountOptions(pool.Spec.MountOptions, !pool.Spec.DisableROMountOption),
		Labels: map[string]string{
			modelhubv1alpha1.LabelManaged:  modelhubv1alpha1.LabelManagedValue,
			modelhubv1alpha1.LabelPool:     pool.Name,
			modelhubv1alpha1.LabelTargetNS: namespace,
		},
	}
	if pool.UID != "" {
		p.OwnerReferences = []metav1.OwnerReference{{
			APIVersion:         modelhubv1alpha1.GroupVersion.String(),
			Kind:               "ClusterModelPool",
			Name:               pool.Name,
			UID:                pool.UID,
			BlockOwnerDeletion: new(false),
		}}
	}
	switch {
	case pool.Spec.Source.CSI != nil:
		c := pool.Spec.Source.CSI
		tmpl := c.VolumeHandleTemplate
		if tmpl == "" {
			tmpl = modelhubv1alpha1.DefaultVolumeHandleTemplate
		}
		p.Source.CSI = &corev1.CSIPersistentVolumeSource{
			Driver:               c.Driver,
			VolumeHandle:         naming.VolumeHandle(tmpl, pool.Name, namespace),
			ReadOnly:             true,
			FSType:               c.FSType,
			VolumeAttributes:     copyMap(c.VolumeAttributes),
			NodePublishSecretRef: c.NodePublishSecretRef.DeepCopy(),
			NodeStageSecretRef:   c.NodeStageSecretRef.DeepCopy(),
		}
	case pool.Spec.Source.NFS != nil:
		p.Source.NFS = &corev1.NFSVolumeSource{
			Server:   pool.Spec.Source.NFS.Server,
			Path:     pool.Spec.Source.NFS.Path,
			ReadOnly: true,
		}
	}
	return p
}

// MountOptions de-duplicates options and appends "ro" when requested.
func MountOptions(opts []string, readOnly bool) []string {
	out := make([]string, 0, len(opts)+1)
	for _, o := range opts {
		if o == "" || slices.Contains(out, o) || (o == "rw" && readOnly) {
			continue
		}
		out = append(out, o)
	}
	if readOnly && !slices.Contains(out, "ro") {
		out = append(out, "ro")
	}
	return out
}

// PersistentVolume renders the shadow PV, pre-bound to the claim.
func (p Projection) PersistentVolume() *corev1.PersistentVolume {
	return &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:            p.PVName,
			Labels:          copyMap(p.Labels),
			OwnerReferences: slices.Clone(p.OwnerReferences),
		},
		Spec: corev1.PersistentVolumeSpec{
			Capacity:                      corev1.ResourceList{corev1.ResourceStorage: p.Capacity},
			AccessModes:                   []corev1.PersistentVolumeAccessMode{corev1.ReadOnlyMany},
			PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain,
			StorageClassName:              p.StorageClassName,
			MountOptions:                  slices.Clone(p.MountOptions),
			VolumeMode:                    new(corev1.PersistentVolumeFilesystem),
			ClaimRef: &corev1.ObjectReference{
				APIVersion: "v1",
				Kind:       "PersistentVolumeClaim",
				Namespace:  p.Namespace,
				Name:       p.ClaimName,
			},
			PersistentVolumeSource: *p.Source.DeepCopy(),
		},
	}
}

// PersistentVolumeClaim renders the shadow PVC bound to the PV by name.
func (p Projection) PersistentVolumeClaim() *corev1.PersistentVolumeClaim {
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:            p.ClaimName,
			Namespace:       p.Namespace,
			Labels:          copyMap(p.Labels),
			OwnerReferences: slices.Clone(p.OwnerReferences),
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadOnlyMany},
			StorageClassName: new(p.StorageClassName),
			VolumeName:       p.PVName,
			VolumeMode:       new(corev1.PersistentVolumeFilesystem),
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: p.Capacity},
			},
		},
	}
}

func copyMap(in map[string]string) map[string]string {
	if in == nil {
		return nil
	}
	out := make(map[string]string, len(in))
	maps.Copy(out, in)
	return out
}
