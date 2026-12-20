# Releasing

How a release of 0xPulse is cut. The workflow `.github/workflows/release.yml`
does the building and the packaging; the human does the decisions. The
workflow never commits to the repository: `CHANGELOG.md` is committed by hand
before the tag is pushed, and the draft release is read and published by the
owner.

## What a tag produces

Pushing a tag `v*` (the pattern is `v<major>.<minor>.<patch>` with an
optional pre-release suffix, for example `v0.1.0` or `v0.1.0-test`) runs one
workflow that produces:

| Artifact | Where it lands |
|---|---|
| `ghcr.io/0xmajor0x/0xpulse/manager:<tag>` | the manager image, `linux/amd64` and `linux/arm64` |
| `ghcr.io/0xmajor0x/0xpulse/plugin-taints:<tag>` | the taints plugin image, both platforms |
| `ghcr.io/0xmajor0x/0xpulse/plugin-params:<tag>` | the params plugin image, both platforms |
| `oci://ghcr.io/0xmajor0x/charts/0xpulse:<tag without v>` | the Helm chart, packaged with the version and the app version of the tag |
| `<tag>.tgz`, `install-kustomize.yaml`, `<image>.spdx.json` | assets of a **draft** GitHub release |

The images are built from the same Dockerfiles as `make docker-build` and
`make docker-build-plugins`: the binaries are cross-compiled on the runner
(`CGO_ENABLED=0`, the static build the images require), one image is pushed
per platform and digest, and the two digests are joined into one manifest
list per image. The digest the job log prints is the digest of that list.
Every image is attested with build provenance
(`actions/attest-build-provenance`, pushed to the registry) and carries an
SPDX SBOM (syft), which is attached to the release. The `install-kustomize.yaml`
asset is `kustomize build config/default` with the manager image set to the
released one - the manifest of `make build-installer IMG=...` under its
release name.

A draft release is not public. Its body carries the notes (see below) and a
checklist for the owner; publishing it is the last step.

## What `latest` means

`latest` (and the floating tags `v<major>.<minor>` and `v<major>`) follows
the newest tag that is a release: a plain `v<major>.<minor>.<patch>`. A tag
with a pre-release suffix, `v0.1.0-test`, gets its exact tag only - a test
release never moves `latest`. Cutting a new release moves the floating tags
to the new images in the same workflow run; nothing else moves them.

## Cutting a release

From a clean checkout of `main` (the tag must carry what you release):

1. Run the notes script and commit the changelog. The script reads the
   repository only, it needs no token:

   ```sh
   ./hack/release-notes.sh "$(git describe --tags --abbrev=0)" v0.2.0 >> CHANGELOG.md
   ```

   It prints one `## v0.2.0` heading and one bullet per pull request merged
   since the previous tag (the merge titles with their numbers). For the
   first release, leave out the previous tag and the script starts at the
   root commit. Commit `CHANGELOG.md` through a pull request and merge it.

   There is no `CHANGELOG.md` in the tree yet and there is no tag yet: the
   first release creates the file in that commit, and the notes script is
   called with the tag alone (`./hack/release-notes.sh v0.1.0 >>
   CHANGELOG.md`); the command with `git describe` above is for every
   release after the first.

2. Tag `main` and push the tag:

   ```sh
   git tag v0.2.0 && git push origin v0.2.0
   ```

3. Wait for the `Release` workflow run of the tag to finish. It pushes the
   images and the chart and creates the **draft** release.

4. Read the draft: the notes, the assets (chart archive,
   `install-kustomize.yaml`, one SBOM per image), the checklist. Fix the
   notes in the draft if you want to say more - editing the draft is safe.

5. Publish the draft. The release then shows the assets under its tag.

Running the workflow of a tag again needs a preparation step: the
`Create the draft release` job calls `gh release create`, which refuses a
second release for the same tag, drafts included. Delete the draft first
(`gh release delete v0.2.0 --yes`) and re-run the workflow of the tag, or
re-run only the failed jobs of the run - the images and the chart are
pushed again under the same tags either way, and a manifest list carries
both platforms whatever was missing before.

## Dry run

Nothing is pushed and no release is created by:

- a pull request that touches the files the workflow reads (the workflow
  itself, `hack/release-notes.sh` and its test, the three Dockerfiles, the
  chart, `config/`), or
- `gh workflow run release.yml` (the input `dry_run` defaults to true).

The dry run builds the images of both platforms, exports them as archives,
scans them for SBOMs, packages the chart (as `0.0.0-dryrun`), renders
`install-kustomize.yaml` with a placeholder image and writes the notes; all
of it goes into workflow artifacts. `gh workflow run release.yml -f
dry_run=false` publishes - it must run on a `v*` tag ref, a dispatch on a
branch is rejected.

## The two things only the owner can do

1. **The visibility of the packages.** The first publish of a package makes
   it private. Set the visibility of `0xpulse/manager`,
   `0xpulse/plugin-taints`, `0xpulse/plugin-params` (under
   `ghcr.io/0xmajor0x/0xpulse/`) and of the chart package
   (`charts/0xpulse` under `ghcr.io/0xmajor0x/`) to public, once each; new
   versions inherit it.
2. **Deleting versions.** The workflow token has `packages: write` and no
   `delete:packages` scope: the image and chart versions of test releases
   (for example the acceptance run of `v0.1.0-test`) stay in the registry
   until the owner deletes them, on the package pages of ghcr.io.

Both are in the checklist of every draft release.

## Verifying a release

```sh
# The manifest list carries both platforms:
docker buildx imagetools inspect ghcr.io/0xmajor0x/0xpulse/manager:v0.2.0

# The attestation is verifiable with gh:
gh attestation verify oci://ghcr.io/0xmajor0x/0xpulse/manager:v0.2.0 -R 0xmajor0x/0xPulse

# The chart of the release:
helm pull oci://ghcr.io/0xmajor0x/charts/0xpulse --version 0.2.0
```
