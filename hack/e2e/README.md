# e2e

`run.sh` runs against the current kube context and needs:

- modelhub installed (any namespace; set `MODELHUB_NAMESPACE`, default `modelhub-system`);
- a ReadWriteMany StorageClass backed by csi-driver-nfs (`E2E_STORAGE_CLASS`, default `shared-nfs`);
- cluster-admin, including permission to impersonate users and groups.

It only touches objects prefixed with `E2E_PREFIX` (default `mhe2e`): three
namespaces, one pool that selects `modelhub.scclabs.dev/e2e=<prefix>`, three
models (a FullWeight base, a LoRA adapter on it and one that must fail to
publish) and one ClusterRoleBinding. Everything is removed on exit unless
`E2E_KEEP=1`.

```sh
make test-e2e
E2E_PREFIX=mytest E2E_BUSYBOX_IMAGE=registry.local/busybox:1.36 hack/e2e/run.sh
```

| Variable | Default | Meaning |
|---|---|---|
| `MODELHUB_NAMESPACE` | `modelhub-system` | release namespace |
| `MODELHUB_IMAGE` | image of the installed deployment | image used to run `modelhub-publish` |
| `E2E_STORAGE_CLASS` | `shared-nfs` | csi-driver-nfs StorageClass for the scratch directory |
| `E2E_BUSYBOX_IMAGE` | `busybox:1.36` | image for test pods |
| `E2E_TIMEOUT` | `180` | seconds to wait for each condition |
| `E2E_KEEP` | `0` | `1` keeps the resources for debugging |

Scenarios (docs/design.md §13): base model plus LoRA adapter from one pool,
wildcard pool mount and its isolation boundary, admission denials (including a
LoRA mounted next to the wrong base version), protection by the
ValidatingAdmissionPolicy and Released re-arm, label removal, namespace
deletion, pool deletion blocked by models, and `modelhub-publish` refusing
pickle weights and symlink escapes while recording digest, ServingProfile and
LoRASpec for compliant models.
