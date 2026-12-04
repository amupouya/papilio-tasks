#!/usr/bin/env bash
set -euo pipefail

repo_root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
cd "$repo_root"

if [[ ! -x .venv/bin/python ]]; then
    python3 -m venv .venv
fi

python=.venv/bin/python
extras=${1-all,taskiq-rabbit-dishka}
"$python" -m pip install 'pip>=25.1'

build_dir=$(mktemp -d)
trap 'rm -rf -- "$build_dir"' EXIT
mkdir -p "$build_dir/source" "$build_dir/wheels"

# Build from the current files in a temporary tree. Setuptools writes its
# build metadata there, while ignored local files stay in the checkout.
git ls-files --cached --others --exclude-standard -z |
    while IFS= read -r -d '' path; do
        if [[ -f "$path" || -L "$path" ]]; then
            printf '%s\0' "$path"
        fi
    done |
    tar -c -f - --null -T - |
    tar -x -f - -C "$build_dir/source"

"$python" -m pip wheel --no-deps --wheel-dir "$build_dir/wheels" "$build_dir/source"
wheels=("$build_dir"/wheels/*.whl)

# Replace any existing editable install even when the version is unchanged.
"$python" -m pip install --no-deps --force-reinstall "${wheels[0]}"
"$python" -m pip install --group dev "${wheels[0]}${extras:+[$extras]}"
"$python" -m pip check
