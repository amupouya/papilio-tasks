#!/usr/bin/env bash
set -euo pipefail

repo_root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
output_dir=${1:-"$repo_root/dist"}
mkdir -p "$output_dir"
output_dir=$(cd -- "$output_dir" && pwd)

build_dir=$(mktemp -d)
trap 'rm -rf -- "$build_dir"' EXIT
mkdir "$build_dir/source" "$build_dir/dist"

# Keep setuptools metadata in the build tree and omit ignored local files.
cd "$repo_root"
git ls-files --cached --others --exclude-standard -z |
    while IFS= read -r -d '' path; do
        if [[ -f "$path" || -L "$path" ]]; then
            printf '%s\0' "$path"
        fi
    done |
    tar -c -f - --null -T - |
    tar -x -f - -C "$build_dir/source"

python -m build --outdir "$build_dir/dist" "$build_dir/source"
python -m twine check --strict "$build_dir/dist/"*
cp -- "$build_dir/dist/"* "$output_dir/"
