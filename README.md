# Longhorn Instance Manager

[![Build Status](https://github.com/longhorn/longhorn-instance-manager/actions/workflows/build.yml/badge.svg)](https://github.com/longhorn/longhorn-instance-manager/actions/workflows/build.yml)[![Go Report Card](https://goreportcard.com/badge/github.com/longhorn/longhorn-instance-manager)](https://goreportcard.com/report/github.com/longhorn/longhorn-instance-manager)

Longhorn Instance Manager manages engine and replica instances on the node.

## Container Image Signing

The `longhornio/longhorn-instance-manager` images are signed by the [build workflow](./.github/workflows/build.yml) with [Cosign](https://docs.sigstore.dev/cosign/) keyless signing: right after the multi-arch image index is created and pushed, its digest is signed using the GitHub Actions OIDC identity of the workflow, and the signature is stored in the registry and recorded in the Rekor transparency log. Release images and branch builds (`master` and `v*` branches, published as `<branch>-head`) are signed; images published before signing was introduced are not.

Verify an image with [cosign](https://docs.sigstore.dev/cosign/system_config/installation/) v3.1.0 or later. The exact identity ties the signature to the release you expect, so an image signed for another tag is rejected:

```bash
cosign verify docker.io/longhornio/longhorn-instance-manager:${LonghornVersion} \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  --certificate-identity "https://github.com/longhorn/longhorn-instance-manager/.github/workflows/build.yml@refs/tags/${LonghornVersion}"
```

For a branch build, use the branch ref in the identity, such as `build.yml@refs/heads/master` for `master-head`.

Only the multi-arch image index is signed: verify an image by its tag or index digest, not by the digest of a single-platform manifest. The per-architecture `-amd64` and `-arm64` tags, from which the index is created, are not signed.

A mirrored image, such as `docker.io/rancher/mirrored-longhornio-longhorn-instance-manager`, keeps the same digest. If its signature was not mirrored with it, read the signature from the original repository:

```bash
COSIGN_REPOSITORY=docker.io/longhornio/longhorn-instance-manager cosign verify <mirrored-image> ...
```

To mirror an image together with its signature, copy its OCI referrers as well, for example with `regctl image copy --referrers`.
