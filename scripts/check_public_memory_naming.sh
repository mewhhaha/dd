#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

pattern='\b[a]ctor\b|\b[A]ctor\b|\b[A][C][T][O][R]\b|[a]ctor_|_[a]ctor|[A]ctor[A-Z]|[A][C][T][O][R]_'

if command -v rg >/dev/null 2>&1; then
  matches="$(
    rg -n --hidden -S "$pattern" \
      . \
      -g '!target/**' \
      -g '!.git/**' \
    || true
  )"
else
  matches="$(
    git grep -n -E "$pattern" -- . ':!target' \
      | sed 's|^|./|' \
    || true
  )"
fi

if [[ -z "$matches" ]]; then
  exit 0
fi

unexpected=()
while IFS= read -r line; do
  [[ -z "$line" ]] && continue
  [[ "$line" == ./scripts/check_public_memory_naming.sh:* ]] && continue
  content="${line#*:}"
  content="${content#*:}"
  content="${content#"${content%%[![:space:]]*}"}"
  # Only explicit rejection fixtures may name the retired type.
  case "${line%%:*}:$content" in
    *) ;;
  esac
  unexpected+=("$line")
done <<< "$matches"

if ((${#unexpected[@]} > 0)); then
  printf 'unexpected legacy memory naming drift:\n' >&2
  printf '%s\n' "${unexpected[@]}" >&2
  exit 1
fi
