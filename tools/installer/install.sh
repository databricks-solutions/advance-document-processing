#!/usr/bin/env bash
set -euo pipefail
# Install the document-processing factory (pipeline-intake + component skills) and the forge release it pins.
FACTORY_VERSION=""                                       # release tag; tools/build_release.py stamps it (empty in a checkout)
FACTORY_GITHUB="databricks-solutions/advance-document-processing"
FACTORY_SHA256=""                                        # SHA-256 of factory-skills-<tag>.tar.gz; stamped with it
FORGE_VERSION=""                                         # the forge release this factory release pins (FORGE_PIN)
FORGE_GITHUB=""
FORGE_INSTALLER_SHA256=""                                # SHA-256 of that forge release's install.sh

FACTORY_RELEASE_URL="${FACTORY_RELEASE_URL:-https://github.com/$FACTORY_GITHUB/releases/download}"
FORGE_RELEASE_URL="${FORGE_RELEASE_URL:-https://github.com/$FORGE_GITHUB/releases/download}"
TOOLS_ALL="claude codex copilot cursor gemini antigravity opencode kiro windsurf"

usage() {
    cat <<USAGE
Install the document-processing factory for your coding agent:
  1. The factory skills (pipeline-intake and the component skills), $FACTORY_VERSION.
  2. Forge $FORGE_VERSION, with forge's own installer (the Databricks base skills, the MCP server, forge's checks).

Usage: install.sh [options]

  -g, --global             Install for your user, in every project, instead of one project
  -d, --dir DIR            Project to install into (default: the current directory)
  -t, --tools LIST         Comma-separated agents (default: claude): ${TOOLS_ALL// /,}
  -p, --profile NAME       Databricks CLI profile for forge's MCP server
      --no-mcp             Skip the Databricks MCP server (passed to forge's installer)
      --skip-forge         Install only the factory skills
      --dry-run            Print the plan and change nothing
  -y, --yes                Don't ask for confirmation
  -v, --version            Print the installer's version
  -h, --help               Show this help

Environment: FACTORY_RELEASE_URL, FORGE_RELEASE_URL download from a mirror instead of GitHub.
USAGE
}

msg() { printf '%s\n' "$*"; }
step() { printf '\n%s\n' "$*"; }
die() { printf 'Error: %s\n' "$*" >&2; exit 1; }

SCOPE="project"; BASE_DIR="$PWD"; TOOLS_CSV="claude"; PROFILE=""; NO_MCP=false; SKIP_FORGE=false; DRY_RUN=false; YES=false
while [ $# -gt 0 ]; do
    case $1 in
        -g|--global) SCOPE="global"; shift ;;
        -d|--dir) [ $# -ge 2 ] || die "--dir needs a folder"; BASE_DIR="$(cd "$2" 2>/dev/null && pwd)" || die "No such folder: $2"; shift 2 ;;
        -t|--tools) [ $# -ge 2 ] || die "--tools needs a list"; TOOLS_CSV="$2"; shift 2 ;;
        -p|--profile) [ $# -ge 2 ] || die "--profile needs a name"; PROFILE="$2"; shift 2 ;;
        --no-mcp) NO_MCP=true; shift ;;
        --skip-forge) SKIP_FORGE=true; shift ;;
        --dry-run) DRY_RUN=true; shift ;;
        -y|--yes) YES=true; shift ;;
        -v|--version) msg "${FACTORY_VERSION:-checkout}"; exit 0 ;;
        -h|--help) usage; exit 0 ;;
        *) die "Unknown option: $1 (see --help)" ;;
    esac
done
[ -n "$FACTORY_VERSION" ] || die "This is a checkout copy; install from a release's install.sh (it has the version and checksums written in)"
TOOLS="$(echo "$TOOLS_CSV" | tr ',' ' ')"
for t in $TOOLS; do
    case " $TOOLS_ALL " in *" $t "*) ;; *) die "Unknown agent: $t (use: ${TOOLS_ALL// /,})" ;; esac
done

# Skills directory for one agent: the same table as forge's install.sh (a test keeps them equal).
tool_dir() {
    if [ "$SCOPE" = "global" ]; then
        case $1 in
            claude)      echo "$HOME/.claude/skills" ;;
            codex)       echo "$HOME/.agents/skills" ;;
            copilot)     echo "$HOME/.github/skills" ;;
            cursor)      echo "$HOME/.cursor/skills" ;;
            gemini)      local root="${GEMINI_CLI_HOME:-$HOME}"; echo "${root%/}/.gemini/skills" ;;
            antigravity) echo "$HOME/.gemini/antigravity/skills" ;;
            opencode)    echo "$HOME/.config/opencode/skills" ;;
            kiro)        echo "$HOME/.kiro/skills" ;;
            windsurf)    echo "$HOME/.codeium/windsurf/skills" ;;
        esac
    else
        case $1 in
            claude)            echo "$BASE_DIR/.claude/skills" ;;
            codex|antigravity) echo "$BASE_DIR/.agents/skills" ;;
            copilot)           echo "$BASE_DIR/.github/skills" ;;
            cursor)            echo "$BASE_DIR/.cursor/skills" ;;
            gemini)            echo "$BASE_DIR/.gemini/skills" ;;
            opencode)          echo "$BASE_DIR/.opencode/skills" ;;
            kiro)              echo "$BASE_DIR/.kiro/skills" ;;
            windsurf)          echo "$BASE_DIR/.windsurf/skills" ;;
        esac
    fi
}

skill_dirs() {
    local tool
    for tool in $TOOLS; do tool_dir "$tool"; done | awk '!seen[$0]++'
}

sha256_of() {
    if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1" | awk '{print $1}'; else shasum -a 256 "$1" | awk '{print $1}'; fi
}

fetch() {  # url, dest, expected sha256, what
    curl -fsSL "$1" -o "$2" || die "Couldn't download $4 from $1"
    local actual; actual="$(sha256_of "$2")"
    [ "$actual" = "$3" ] || die "Checksum mismatch for $4: expected $3, got $actual. Nothing was installed from it."
}

command -v curl >/dev/null 2>&1 || die "curl is needed to download the release"
command -v sha256sum >/dev/null 2>&1 || command -v shasum >/dev/null 2>&1 || die "Neither sha256sum nor shasum is installed; one is needed to verify downloads"
command -v uv >/dev/null 2>&1 || msg "Note: uv isn't installed; the intake runs with 'uv run' (https://docs.astral.sh/uv/)."

WORK_DIR="$(mktemp -d)"
trap 'rm -rf "$WORK_DIR"' EXIT

step "Preparing (nothing is installed until you confirm)"
ARCHIVE="$WORK_DIR/factory-skills.tar.gz"
fetch "$FACTORY_RELEASE_URL/$FACTORY_VERSION/factory-skills-$FACTORY_VERSION.tar.gz" "$ARCHIVE" "$FACTORY_SHA256" "the factory skills"
mkdir -p "$WORK_DIR/skills"
tar -xzf "$ARCHIVE" --strip-components 1 -C "$WORK_DIR/skills" || die "Couldn't unpack the factory skills"
NAMES="$(for d in "$WORK_DIR/skills"/*/; do if [ -f "$d/SKILL.md" ]; then basename "$d"; fi; done)"
[ -n "$NAMES" ] || die "The factory archive has no skills"
msg "  ✓ factory skills $FACTORY_VERSION, checksum verified"
FORGE_SH="$WORK_DIR/forge-install.sh"
if [ "$SKIP_FORGE" != true ]; then
    fetch "$FORGE_RELEASE_URL/$FORGE_VERSION/install.sh" "$FORGE_SH" "$FORGE_INSTALLER_SHA256" "forge $FORGE_VERSION's installer"
    msg "  ✓ forge $FORGE_VERSION's installer, checksum verified"
fi

step "Plan"
msg "  Scope:        $SCOPE ($([ "$SCOPE" = global ] && echo "$HOME" || echo "$BASE_DIR"))"
msg "  Agents:       $TOOLS_CSV"
msg "  Skills dirs:  $(skill_dirs | tr '\n' ' ')"
msg "  Factory:      $FACTORY_VERSION from $FACTORY_GITHUB: $(echo $NAMES)"
msg "                (folders of the same name are replaced whole)"
if [ "$SKIP_FORGE" = true ]; then
    msg "  Forge:        skipped (--skip-forge)"
else
    msg "  Forge:        $FORGE_VERSION from $FORGE_GITHUB, with forge's installer$([ "$NO_MCP" = true ] && echo " (--no-mcp)")"
fi
if [ "$DRY_RUN" = true ]; then
    msg ""; msg "Dry run: nothing was changed."; exit 0
fi
if [ "$YES" != true ]; then
    if ( : < /dev/tty ) 2>/dev/null; then
        printf '\nProceed? [y/N] ' > /dev/tty
        read -r answer < /dev/tty || answer=""
        case "$answer" in y|Y|yes|YES) ;; *) msg "Cancelled; nothing was changed."; exit 0 ;; esac
    else
        die "No terminal to confirm on. Rerun with --yes to install without confirming."
    fi
fi

step "Factory skills"
skill_dirs | while IFS= read -r dir; do
    mkdir -p "$dir" || die "Couldn't create $dir"
    for name in $NAMES; do
        rm -rf "${dir:?}/$name"
        cp -R "$WORK_DIR/skills/$name" "$dir/$name"
    done
    printf '{\n  "factory_repo": "%s",\n  "factory_version": "%s",\n  "forge_release": "%s",\n  "forge_repo": "%s"\n}\n' \
        "$FACTORY_GITHUB" "$FACTORY_VERSION" "$FORGE_VERSION" "$FORGE_GITHUB" > "$dir/pipeline-intake/factory.json"
    msg "  ✓ $(echo $NAMES | wc -w | tr -d ' ') skills → $dir"
done

if [ "$SKIP_FORGE" = true ]; then
    step "Done"
    msg "  Forge skipped. Start the intake with the pipeline-intake skill."
    exit 0
fi

step "Forge $FORGE_VERSION"
set -- --yes
if [ "$SCOPE" = global ]; then set -- "$@" --global; else set -- "$@" --dir "$BASE_DIR"; fi
set -- "$@" --tools "$TOOLS_CSV"
[ -n "$PROFILE" ] && set -- "$@" --profile "$PROFILE"
[ "$NO_MCP" = true ] && set -- "$@" --no-mcp
export FORGE_RELEASE_URL
status=0
bash "$FORGE_SH" "$@" || status=$?
if [ "$status" -ne 0 ]; then
    msg ""
    msg "Factory skills are installed; forge failed (exit $status)."
    msg "Rerun forge with: FORGE_RELEASE_URL=$FORGE_RELEASE_URL bash <(curl -fsSL $FORGE_RELEASE_URL/$FORGE_VERSION/install.sh) $(printf '%q ' "$@")"
    exit "$status"
fi
step "Done"
msg "  Start with the pipeline-intake skill; after its handoff, type /forge in the project folder."
