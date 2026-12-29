#!/usr/bin/env bash
# Called by the serialized main-branch CI run after both native image jobs pass.
set -euo pipefail

repo="repos/$GITHUB_REPOSITORY"
image="ghcr.io/$(printf %s "$GITHUB_REPOSITORY" | tr "[:upper:]" "[:lower:]")"
tip=$(gh api "$repo/git/ref/heads/main" --jq .object.sha)
if [[ "$tip" != "$GITHUB_SHA" ]]; then
    echo "A newer main commit is queued for verification."
    exit 0
fi

version=$(git tag --points-at "$GITHUB_SHA" --sort=-version:refname |
    sed -nE '/^[0-9]{4}\.[0-9]{2}\.[0-9]+$/p' | sed -n '1p')
state=unreserved
if [[ -n "$version" ]]; then
    # A retry can find a reserved tag, an incomplete draft, or a public release.
    state=$(gh api --paginate "$repo/releases?per_page=100" |
        jq -r --arg tag "$version" '.[] | select(.tag_name == $tag) | if .draft then "draft" else "published" end')
else
    month=$(date -u +%Y.%m)
    micro=$(git tag --list "$month.*" | awk -F. '
        NF == 3 && $3 ~ /^[0-9]+$/ && $3 + 1 > next_micro {next_micro = $3 + 1}
        END {print next_micro + 0}')
    version="$month.$micro"
fi

printf '%s\n' "$GH_TOKEN" | docker login ghcr.io --username "$GITHUB_ACTOR" --password-stdin
if [[ "$state" != published ]]; then
    work=$(mktemp -d)
    for arch in amd64 arm64; do
        dir="$work/candidates/$arch"
        gh run download "$GITHUB_RUN_ID" --repo "$GITHUB_REPOSITORY" \
            --name "svincolo-review-$arch" --dir "$dir"
        (cd "$dir" && sha256sum --check SHA256SUMS)
    done
    digest=$(python3 scripts/prepare-release.py "$work/candidates" "$work" "$GITHUB_SHA" "$version")
    python3 scripts/prepare-release.py --verify "$work/assets"
    # On a retry the new tag already points at this commit, so search from its parent.
    previous=$(git describe --tags --abbrev=0 --match '[0-9]*.[0-9]*.[0-9]*' "$GITHUB_SHA^" 2>/dev/null || true)
    if [[ -n "$previous" ]]; then
        printf '\n## Changes since %s\n\n' "$previous"
        git log --format='- %s' "$previous..$GITHUB_SHA"
    fi > "$work/changes.md"
    cd "$work/assets"
    sha256sum svincolo-linux-* svincolo-collector.tar.gz LICENSE ATTRIBUTION.json release.json RELEASE.md > SHA256SUMS
    cosign sign-blob --yes --bundle SHA256SUMS.sigstore.json SHA256SUMS

    # Reserve the version for this commit before writing a registry tag.
    if [[ "$state" == unreserved ]]; then
        gh api --method POST "$repo/git/refs" -f "ref=refs/tags/$version" -f "sha=$GITHUB_SHA" >/dev/null
    fi
    skopeo copy --all --preserve-digests "oci:$work/image:release" "docker://$image:$version"
    actual=$(skopeo inspect --raw "docker://$image:$version" | sha256sum)
    [[ "sha256:${actual%% *}" == "$digest" ]]
    cosign sign --yes "$image@$digest"

    if [[ "$state" != draft ]]; then
        gh release create "$version" --repo "$GITHUB_REPOSITORY" --verify-tag --draft --title "$version" \
            --notes "Svincolo for Linux amd64 and arm64."
    fi
    gh release upload "$version" --repo "$GITHUB_REPOSITORY" --clobber ./*
    {
        cat RELEASE.md "$work/changes.md"
        printf '\nLinux amd64 and arm64. Container %s. Signed image index %s.\n' "$image:$version" "$image@$digest"
    } > "$work/notes.md"
    gh release edit "$version" --repo "$GITHUB_REPOSITORY" --draft=false --latest \
        --notes-file "$work/notes.md"
fi

# Also completes a retry that previously published the release but failed here.
skopeo copy --all --preserve-digests "docker://$image:$version" "docker://$image:stable"
