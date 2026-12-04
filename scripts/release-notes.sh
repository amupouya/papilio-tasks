#!/usr/bin/env bash
set -euo pipefail
shopt -s nullglob

repo_root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
tag=${1:?Pass the release tag.}
dist_dir=${2:-"$repo_root/dist"}
version=$(cd "$repo_root" && python -c 'import tomllib; print(tomllib.load(open("pyproject.toml", "rb"))["project"]["version"])')
if [[ "$tag" != "v$version" ]]; then
    printf 'Tag %s does not match package version %s\n' "$tag" "$version" >&2
    exit 1
fi

archives=("$dist_dir"/*.tar.gz)
if (( ${#archives[@]} != 1 )); then
    printf 'Expected one source distribution in %s\n' "$dist_dir" >&2
    exit 1
fi

notes=$(tar -xOf "${archives[0]}" --wildcards '*/CHANGELOG.md' |
    awk -v heading="## $version" '
        $0 == heading { section=1; matches++; next }
        /^## / { section=0 }
        section { print }
        END { if (matches != 1) exit 1 }
    ')
grep -q '[^[:space:]]' <<< "$notes"
printf '%s\n' "$notes"
