#!/usr/bin/env bash
set -euo pipefail
shopt -s nullglob

repo_root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
profile=${1:-${PAPILIO_TEST_PROFILE:-base}}
dist_dir=${2:-"$repo_root/dist"}
wheels=("$dist_dir"/*.whl)
if (( ${#wheels[@]} != 1 )); then
    printf 'Expected one wheel in %s\n' "$dist_dir" >&2
    exit 1
fi

target=${wheels[0]}
if [[ "$profile" != base ]]; then
    target="$target[$profile]"
fi

python -m pip install --upgrade 'pip>=25.1'
python -m pip install --group "$repo_root/pyproject.toml:test" "$target"
python -m pip check
