#!/usr/bin/env bash
# check_docs.sh — keep the contributor docs honest.
#
# Two claims are verified for AGENTS.md and CLAUDE.md:
#   1. every backticked `make <target>` phrase names a target the Makefile defines;
#   2. every backticked token that looks like a repository path exists in the tree.
#
# A doc that references a deleted file or a renamed target fails the build instead
# of quietly misleading the next contributor (human or AI).
#
# Tokens are treated as paths only when they contain a slash and no whitespace.
# Placeholders (`<name>`) and shell expansions are skipped; globs are resolved
# against the working tree (not the git index, so fresh generated files count).
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

DOCS=(AGENTS.md CLAUDE.md)
status=0

is_defined_target() {
  local query="$1"
  grep -Eq "^${query}([[:space:]]*:|[[:space:]]*##)" Makefile ||
    grep -Eq "^\.PHONY:.*[[:space:]]${query}([[:space:]]|$)" Makefile
}

# glob_hits prints how many existing paths a wildcard-bearing token matches
# (0 for tokens without wildcards). find -path treats `*` as matching across
# directories; `**/` additionally gets a zero-directory reading.
glob_hits() {
  local token="$1"

  case "$token" in
  *'*'*) ;;
  *) printf '0\n'; return ;;
  esac

  local deep="${token//\*\*\//*/}"
  local shallow="${token//\*\*\//}"
  local total

  total=$(find . -path "./$deep" -print 2>/dev/null | wc -l)
  if [ "$deep" != "$shallow" ]; then
    total=$((total + $(find . -path "./$shallow" -print 2>/dev/null | wc -l)))
  fi

  printf '%s\n' "$total"
}

for doc in "${DOCS[@]}"; do
  if [ ! -f "$doc" ]; then
    echo "check-docs: $doc is missing" >&2
    status=1

    continue
  fi

  # `make <target>` phrases must name real targets.
  while IFS= read -r target; do
    if ! is_defined_target "$target"; then
      echo "check-docs: $doc references \`make $target\`, but the Makefile defines no such target" >&2
      status=1
    fi
  done < <(grep -oE '`make [a-zA-Z0-9._/-]+`' "$doc" | sed -E 's/^`make //; s/`$//' | sort -u)

  # Slash-bearing backticked tokens must exist in the tree.
  while IFS= read -r token; do
    case "$token" in
    *'<'* | *'>'* | *'$'* | *' '*) continue ;;
    */*) ;;
    *) continue ;;
    esac

    # Only tokens rooted in an existing top-level entry are repository paths.
    # Anything else (Go import paths like net/http, module specs like
    # github.com/...) is prose about other trees, not a claim about this one.
    if [ ! -e "${token%%/*}" ]; then
      continue
    fi

    if [ -e "$token" ]; then
      continue
    fi

    if [ "$(glob_hits "$token")" -gt 0 ]; then
      continue
    fi

    echo "check-docs: $doc references \`$token\`, which does not exist in the repository" >&2
    status=1
  done < <(grep -oE '`[^`]+`' "$doc" | tr -d '`' | sort -u)
done

if [ "$status" -ne 0 ]; then
  echo "check-docs: failed — fix the doc or the tree, then retry" >&2
  exit 1
fi

echo "check-docs: pass"
