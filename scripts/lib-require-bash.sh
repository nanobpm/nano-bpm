# shellcheck shell=bash
# Shared bash-version gate (#3847). Source it BEFORE any bash >= 4 feature
# (`shopt -s inherit_errexit`, mapfile, declare -A, ${v,,}, coproc, |&).
# On macOS `bash` often resolves to the system bash 3.2; fail loudly then,
# never degrade silently.
#
# require_bash_version [MAJOR MINOR] checks the given version (default: the
# running shell's BASH_VERSINFO) and exits non-zero with a clear message when
# it is older than 4.4. The arguments exist so tests can fake an old bash.
require_bash_version() {
  local major="${1:-${BASH_VERSINFO[0]}}" minor="${2:-${BASH_VERSINFO[1]}}"
  if ((major < 4 || (major == 4 && minor < 4))); then
    echo "error: ${0##*/} needs bash >= 4.4 (running ${major}.${minor})." \
      "macOS: \`brew install bash\` and put its bin directory ahead of /bin in PATH." >&2
    exit 1
  fi
}
require_bash_version
