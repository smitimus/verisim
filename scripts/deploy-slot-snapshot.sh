#!/usr/bin/env bash
# =============================================================================
# deploy-slot-snapshot.sh — materialise base/ + support/ from a commit into a
# dev slot's support snapshot and rebuild the support dev stack on it.
#
# The dev slot's snapshot root (see --dest) is a SNAPSHOT, not a git
# checkout: support/compose.yaml is the compose file the running containers are
# labelled with, and its build contexts are ./generator, ../base/ui and ../ (the
# snapshot root). Nothing pulls a repo fix in by itself, so the tree drifted 14
# files behind and 10 files short of origin/main while `docker ps` still said
# `Up (healthy)` — a hand edit of one port line would have left a stack whose
# generator could never report healthy and whose API could not rebuild
# (t_934de0ca, t_bdcd20ae).
#
# Usage
#   scripts/deploy-slot-snapshot.sh <slot> <ref> [options]
#
#   <slot>   ssh target of the dev slot (`<user>@<host>`, or an ssh alias the
#            operator's own ssh config already resolves), or `local` to deploy
#            into --dest on this host.
#   <ref>    commit-ish in this checkout (sha, tag, branch, origin/main). It is
#            resolved to a full sha up front; an unknown ref is a hard failure
#            with a `git fetch` hint, never a silent fallback to the worktree.
#
# Options
#   --dest DIR         snapshot root on the slot. Deliberately NOT defaulted in
#                      this file — it is a host directory that may already hold
#                      a live database, so the deployment states it (see "WHERE
#                      THE SNAPSHOT ROOT COMES FROM" below).
#   --repo DIR         checkout to archive from (default: this script's parent)
#   --backup-dir DIR   where the pre-refresh tarball lands (default /opt/backups)
#   --ssh-opt OPT      extra option for every ssh call (e.g. -i /path/to/key,
#                      repeated as needed); the slot is often key-only
#   --no-backup        skip the tarball (the in-place rollback still works)
#   --no-build         copy the tree only; leave the running stack alone
#   --no-wait          do not wait for the containers to report healthy
#   --wait-seconds N   health wait budget (default 600)
#   --dry-run          print the plan; stage nothing, write nothing
#   --allow-port-8502  accept a UI host port of 8502 (gas-station's default)
#   --allow-empty-db   accept a data dir with no PG_VERSION on a fresh slot
#   -h | --help
#
# WHERE THE SNAPSHOT ROOT COMES FROM
#
#   The snapshot root is a fact about the MACHINE the stack runs on — a directory
#   that may already hold that machine's live PostgreSQL data dir — so it is not
#   built into this script. Resolution order, first match wins:
#
#     1. --dest DIR
#     2. $VERISIM_SNAPSHOT_ROOT
#     3. a `<slot> <snapshot-root>` row in $VERISIM_SLOTS_CONF, else in
#        slots.conf beside this checkout (gitignored: it names host directories,
#        so it must never be published). The row is keyed by the slot exactly as
#        it is typed on the command line — `106`, `dev` and `root@<host>` are
#        three different keys, so give the alias you actually use.
#
#   With none of those the script stops BEFORE staging anything and says which
#   three it looked at. That is deliberate rather than unhelpful: a default baked
#   in here would be wrong on every host laid out differently, and a wrong root
#   either fails the bind-mount guard below or, on a fresh slot, boots a second,
#   empty database — the failure this whole script exists to prevent.
#
# The three failure modes this script exists to make impossible
#
# 1. CONF is not optional. compose resolves ${CONF:-./_conf} relative to
#    support/, so a plain `docker compose up` in the snapshot writes its
#    PostgreSQL data dir to support/_conf and boots a SECOND, EMPTY database
#    while the real one (~5.5 GB) sits untouched. Nothing is lost, which is what
#    makes it silent: the slot simply "loses" its history. This script passes
#    --env-file (so the setting survives `sudo`, which drops exported
#    variables) and then asserts on the RENDERED config that the postgres bind
#    is <dest>/_conf/<name> before anything is started.
#
# 2. _conf/ is live data, not part of a refresh. It is never inside the artefact
#    (only base/ and support/ are archived) and never deleted. If a running
#    postgres container bind-mounts some other directory, the script refuses
#    instead of starting a second database beside it.
#
# 3. A partial tree is worse than an old one. compose probes
#    /app/dev_healthcheck.py and base/api/main.py imports csv_export /
#    generator_reset, so a half-updated tree can boot looking fine. The tree is
#    staged beside the destination, hashed against the driver's own digest and
#    swapped as a unit; the previous base/ and support/ stay parked until
#    `docker compose config` renders correctly, and are restored if `up` fails.
#
# Exit codes: 0 ok, 1 refused or failed, 2 usage.
# =============================================================================
set -euo pipefail

PROG=${0##*/}
SELF=$(cd "$(dirname "$0")" && pwd)/${0##*/}
BACKUP_DEFAULT=/opt/backups
WAIT_DEFAULT=600

SLOT="" REF="" REPO="" DEST="" INCOMING="" BACKUP_DIR=""
COMMIT="" FILES="" DIGEST="" SOURCE=""
APPLY=0 DRY_RUN=0 BUILD=1 BACKUP=1 WAIT=1 WAIT_SECONDS=$WAIT_DEFAULT
ALLOW_8502=0 ALLOW_EMPTY_DB=0
PRE_ROWS=""
DOCKER=()
SSH_OPTS=()
# Globals the EXIT-time rollback trap reads (see apply_mode).
DEPLOY_PREV="" SWAPPED=0 PRESERVE=()
ENVFILE="" PGDATA="" CONTAINER="" DB_NAME="" DB_USER="" CONF_DIR="" STAMP="" BACKUP_FILE=""

die()  { printf '%s: error: %s\n' "$PROG" "$*" >&2; exit 1; }
note() { printf '==> %s\n' "$*"; }
say()  { printf '    %s\n' "$*"; }
warn() { printf '%s: warning: %s\n' "$PROG" "$*" >&2; }

usage() {
  cat <<'USAGE'
Usage: scripts/deploy-slot-snapshot.sh <slot> <ref> [options]

  <slot>   ssh target of the dev slot (<user>@<host> or an ssh alias), or
           `local` to deploy into --dest on this host.
  <ref>    commit-ish in this checkout (sha, tag, branch, origin/main).

Options: --dest DIR, --repo DIR, --backup-dir DIR, --ssh-opt OPT, --no-backup, --no-build,
         --no-wait, --wait-seconds N, --dry-run, --allow-port-8502,
         --allow-empty-db.  --dest defaults to the deployment's slots.conf row
         ($VERISIM_SLOTS_CONF, else slots.conf beside this checkout) or
         $VERISIM_SNAPSHOT_ROOT — never to a path baked into this file.
         See the header of this file for the reasoning.
USAGE
}

# --------------------------------------------------------------------------
# shared helpers (identical on both sides of the ssh hop, so the digest the
# driver computes is the digest the slot verifies)
# --------------------------------------------------------------------------

_tree_files() {
  ( cd "$1" && find base support -type f | wc -l | tr -d ' ' )
}

_tree_digest() {
  ( cd "$1" && find base support -type f -print0 | LC_ALL=C sort -z | xargs -0 sha256sum ) \
    | sha256sum | cut -d' ' -f1
}

parse_args() {
  while [ $# -gt 0 ]; do
    case "$1" in
      --apply)            APPLY=1 ;;
      --dest)             DEST=${2:?--dest needs a value}; shift ;;
      --incoming)         INCOMING=${2:?--incoming needs a value}; shift ;;
      --commit)           COMMIT=${2:?--commit needs a value}; shift ;;
      --files)            FILES=${2:?--files needs a value}; shift ;;
      --digest)           DIGEST=${2:?--digest needs a value}; shift ;;
      --source)           SOURCE=${2:?--source needs a value}; shift ;;
      --repo)             REPO=${2:?--repo needs a value}; shift ;;
      --backup-dir)       BACKUP_DIR=${2:?--backup-dir needs a value}; shift ;;
      --ssh-opt)          read -r -a _ssh_part <<< "${2:?--ssh-opt needs a value}"; SSH_OPTS+=("${_ssh_part[@]}"); shift ;;
      --wait-seconds)     WAIT_SECONDS=${2:?--wait-seconds needs a value}; shift ;;
      --no-backup)        BACKUP=0 ;;
      --no-build)         BUILD=0 ;;
      --no-wait)          WAIT=0 ;;
      --dry-run)          DRY_RUN=1 ;;
      --allow-port-8502)  ALLOW_8502=1 ;;
      --allow-empty-db)   ALLOW_EMPTY_DB=1 ;;
      -h|--help)          usage; exit 0 ;;
      --)                 shift; break ;;
      -*)                 usage >&2; die "unknown option '$1'" ;;
      *)
        if [ -z "$SLOT" ]; then SLOT=$1
        elif [ -z "$REF" ]; then REF=$1
        else die "unexpected argument '$1'"
        fi
        ;;
    esac
    shift
  done
}

# --------------------------------------------------------------------------
# driver mode — runs where the git checkout lives
# --------------------------------------------------------------------------

# The snapshot root as the DEPLOYMENT defines it. Empty means "this deployment
# has not said", which is a refusal, not a guess — see the header.
_snapshot_root_for() {
  local slot=$1 conf
  if [ -n "${VERISIM_SNAPSHOT_ROOT:-}" ]; then
    printf '%s\n' "$VERISIM_SNAPSHOT_ROOT"
    return 0
  fi
  conf=${VERISIM_SLOTS_CONF:-$(cd "$(dirname "$SELF")/.." && pwd)/slots.conf}
  [ -r "$conf" ] || return 0
  awk -v slot="$slot" '
    /^[[:space:]]*($|#)/ { next }
    $1 == slot          { print $2; exit }
  ' "$conf"
}

driver_mode() {
  local repo=${REPO:-}
  if [ -z "$repo" ]; then
    repo=$(cd "$(dirname "$0")/.." && pwd)
  fi
  local dest=${DEST:-}
  if [ -z "$dest" ]; then
    dest=$(_snapshot_root_for "$SLOT")
  fi
  if [ -z "$dest" ]; then
    die "no snapshot root for slot '$SLOT'.
       Pass --dest DIR, set VERISIM_SNAPSHOT_ROOT, or add a
       '<slot> <snapshot-root>' row to ${VERISIM_SLOTS_CONF:-<checkout>/slots.conf}.
       The root is not defaulted here on purpose: it may already hold a live
       database, and a wrong guess is how a stack boots a second, empty one."
  fi

  [ -e "$repo/.git" ] || die "$repo is not a git checkout (use --repo DIR)"

  local sha
  sha=$(git -C "$repo" rev-parse --verify --quiet "${REF}^{commit}") \
    || die "unknown ref '$REF' in $repo — run: git -C $repo fetch origin"

  git -C "$repo" cat-file -e "$sha:base/api/main.py" 2>/dev/null \
    || die "$sha has no base/api/main.py — not a verisim commit?"
  git -C "$repo" cat-file -e "$sha:support/compose.yaml" 2>/dev/null \
    || die "$sha has no support/compose.yaml — not a verisim commit?"

  # A slot is here to run what main has. Deploying a branch commit is legitimate
  # (that is how a fix is proven on a real stack) but it is how a slot silently
  # regressed: a pinned image carried a feature main did not have, and the next
  # main-based deploy dropped it (t_c9ea180f). Say it out loud.
  if git -C "$repo" rev-parse --verify --quiet origin/main >/dev/null; then
    local ref_commit main_commit
    ref_commit=$(git -C "$repo" rev-parse "$sha")
    main_commit=$(git -C "$repo" rev-parse origin/main)
    if [ "$ref_commit" != "$main_commit" ] \
       && ! git -C "$repo" merge-base --is-ancestor "$sha" origin/main; then
      warn "$sha is NOT an ancestor of origin/main ($main_commit)."
      warn "You are deploying an unmerged tree; name the branch in the card so the"
      warn "next main-based refresh does not silently drop what it adds."
    fi
  fi

  local stage
  stage=$(mktemp -d "${TMPDIR:-/tmp}/verisim-slot.XXXXXX")
  # shellcheck disable=SC2064  # $stage is resolved now, on purpose
  trap "rm -rf '$stage'" EXIT

  git -C "$repo" archive --format=tar "$sha" base support | tar -xf - -C "$stage" \
    || die "cannot archive base/ + support/ from $sha"
  FILES=$(_tree_files "$stage")
  DIGEST=$(_tree_digest "$stage")
  [ "${FILES:-0}" -ge 2 ] || die "the archive from $sha held $FILES files — not base/ + support/"

  SOURCE="$(hostname 2>/dev/null || echo unknown):$repo"

  note "commit   $(git -C "$repo" rev-parse --short=12 "$sha")  ($REF)"
  note "tree     base/ + support/, $FILES files, sha256 $DIGEST"
  note "target   $SLOT:$dest"
  note "stack    $([ "$BUILD" = 1 ] && echo 'docker compose up -d --build' || echo 'not touched (--no-build)')"
  if [ "$BACKUP" = 1 ]; then
    note "backup   ${BACKUP_DIR:-$BACKUP_DEFAULT}/$(basename "$dest")-pre-<ref>-<utc>.tar.gz"
  else
    note "backup   skipped (--no-backup)"
  fi

  if [ "$DRY_RUN" = 1 ]; then
    note "dry run — nothing was written"
    return 0
  fi

  local -a pass=()
  if [ "$BUILD" = 0 ]; then pass+=(--no-build); fi
  if [ "$BACKUP" = 0 ]; then pass+=(--no-backup); fi
  if [ "$WAIT" = 0 ]; then pass+=(--no-wait); fi
  if [ "$ALLOW_8502" = 1 ]; then pass+=(--allow-port-8502); fi
  if [ "$ALLOW_EMPTY_DB" = 1 ]; then pass+=(--allow-empty-db); fi
  pass+=(--wait-seconds "$WAIT_SECONDS")
  if [ -n "$BACKUP_DIR" ]; then pass+=(--backup-dir "$BACKUP_DIR"); fi

  local -a apply_args=(
    --apply
    --dest "$dest"
    --incoming "$dest/.incoming"
    --commit "$sha"
    --files "$FILES"
    --digest "$DIGEST"
    --source "$SOURCE"
  )
  apply_args+=("${pass[@]}")

  # Stage beside the destination: the swap is then a rename on one filesystem,
  # and a transfer that dies half way leaves the live tree untouched.
  note "staging"
  if [ "$SLOT" = local ]; then
    mkdir -p "$dest"
    rm -rf "$dest/.incoming"
    mkdir -p "$dest/.incoming"
    tar -cf - -C "$stage" base support | tar -xf - -C "$dest/.incoming"
    "${BASH:-bash}" "$SELF" "${apply_args[@]}"
  else
    ssh -o BatchMode=yes -o ConnectTimeout=10 "${SSH_OPTS[@]}" "$SLOT" \
      "mkdir -p $(printf '%q' "$dest") && rm -rf $(printf '%q' "$dest/.incoming") && mkdir -p $(printf '%q' "$dest/.incoming")" \
      || die "cannot prepare $dest on $SLOT"
    tar -czf - -C "$stage" base support \
      | ssh -o BatchMode=yes -o ConnectTimeout=10 "${SSH_OPTS[@]}" "$SLOT" "tar -xzf - -C $(printf '%q' "$dest/.incoming")" \
      || die "transfer of base/ + support/ to $SLOT failed"

    local cmd="bash -s --" a
    for a in "${apply_args[@]}"; do
      cmd+=" $(printf '%q' "$a")"
    done
    ssh -o BatchMode=yes -o ConnectTimeout=10 "${SSH_OPTS[@]}" "$SLOT" "$cmd" < "$SELF" \
      || die "the apply step on $SLOT failed (nothing was swapped unless it said otherwise)"
  fi
}

# --------------------------------------------------------------------------
# apply mode — runs on the slot, against the staged tree
# --------------------------------------------------------------------------

_docker_init() {
  if docker info >/dev/null 2>&1; then
    DOCKER=(docker)
  elif sudo -n docker info >/dev/null 2>&1; then
    DOCKER=(sudo -n docker)
  else
    die "cannot talk to the docker daemon (run as root or join the docker group)"
  fi
}

_psql() {  # best effort: empty output means "could not ask", never "zero"
  "${DOCKER[@]}" exec "$CONTAINER" psql -U "$DB_USER" -d "$DB_NAME" -tAc "$1" 2>/dev/null \
    | tr -d '[:space:]' || true
}

_wait_healthy() {
  local deadline=$(( $(date +%s) + WAIT_SECONDS )) ids id state pending
  while :; do
    ids=$("${DOCKER[@]}" compose --env-file "$ENVFILE" -f "$DEST/support/compose.yaml" ps -q 2>/dev/null || true)
    [ -n "$ids" ] || die "docker compose ps reports no containers — the stack did not start"
    pending=0
    for id in $ids; do
      state=$("${DOCKER[@]}" inspect -f \
        '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$id" 2>/dev/null || echo unknown)
      case "$state" in
        healthy) ;;
        starting|created|running) pending=1 ;;
        *) die "container $("${DOCKER[@]}" inspect -f '{{.Name}}' "$id" 2>/dev/null) is '$state' — see: docker compose -f $DEST/support/compose.yaml logs" ;;
      esac
    done
    if [ "$pending" = 0 ]; then
      note "all containers healthy"
      return 0
    fi
    if [ "$(date +%s)" -ge "$deadline" ]; then
      warn "still starting after ${WAIT_SECONDS}s; leaving the stack up. Check with:"
      warn "  docker compose -f $DEST/support/compose.yaml ps"
      return 0
    fi
    sleep 5
  done
}

_write_readme() {
  local file="$DEST/README.snapshot.md"
  cat > "$file" <<'TEMPLATE'
# @NAME@ — deployed snapshot, not a git checkout

**Generated by `scripts/deploy-slot-snapshot.sh` — do not hand-edit; change the
script and redeploy.**

This directory is what the **support** dev stack on this host actually runs.
`support/compose.yaml` is the compose file the running containers are labelled
with, and its build contexts are `./generator`, `../base/ui` and `../` (the root
of this directory). There is no `.git`, so nothing pulls a repo fix in by
itself — this file records exactly which commit the tree came from.

## Provenance

| Item | Value |
|---|---|
| Source | `verisim` `@SHA@` |
| Deployed | @STAMP@ from `@SOURCE@` |
| Tree | `base/` + `support/`, @FILES@ files, sha256 `@DIGEST@` |
| Previous tree backup | `@BACKUP@` |
| Live data dir (never touched by a refresh) | `@PGDATA@` |

## What is NOT from the repo

* `_conf/` — the **live PostgreSQL data directory** (`@PGDATA@`), bind-mounted at
  `/var/lib/postgresql`. Never part of an artefact; never deleted.
* `.dockerignore` — keeps `_conf/` out of the API build context, which is this
  whole directory (`context: ../`). Created by the script if absent.
* this README.

## Refresh procedure

```bash
# from a host holding the repo — never hand-edit single lines: the default port
# lives in switch.sh, support/compose.yaml, support/compose.test.yaml and
# support/standalone/Dockerfile, and the health probes and imports move with it
scripts/deploy-slot-snapshot.sh <slot> origin/main
```

The script stages `base/` + `support/` from the commit beside the destination,
verifies the digest, backs up the previous tree, swaps it in, renders
`docker compose config` and refuses to start a stack whose postgres bind is not
`@CONF@` — then runs `docker compose up -d --build` with `CONF` passed through
`--env-file` (an exported `CONF` does not survive `sudo`).

`CONF` is REQUIRED. The compose default `${CONF:-./_conf}` is relative to
`support/`, so getting it wrong does not lose data (the old dir stays); it
silently starts a second, empty database and the slot "loses" its history.

## Schema note

The generator bootstraps `schema.sql` only when `control.generator_state` is
absent, so a **new column never reaches an existing data dir** from a refresh.
`support/standalone/migrations/*.sql` is the path for that, and only the
standalone image's entrypoint applies it — the dev stack does not. Check before
rebuilding a generator against an old data dir:

```bash
docker exec verisim-support-dev-postgres psql -U verisim -d support -c \
  "select table_schema||'.'||table_name from information_schema.columns where column_name='updated_at'"
```
TEMPLATE

  local backup_display=${BACKUP_FILE:-none}
  _sed_i "s|@NAME@|$(basename "$DEST")|g" "$file"
  _sed_i "s|@SHA@|$COMMIT|g" "$file"
  _sed_i "s|@STAMP@|$STAMP|g" "$file"
  _sed_i "s|@SOURCE@|$SOURCE|g" "$file"
  _sed_i "s|@FILES@|$FILES|g" "$file"
  _sed_i "s|@DIGEST@|$DIGEST|g" "$file"
  _sed_i "s|@BACKUP@|$backup_display|g" "$file"
  _sed_i "s|@PGDATA@|$PGDATA|g" "$file"
  _sed_i "s|@CONF@|$CONF_DIR|g" "$file"
}

_sed_i() {  # portable in-place sed (GNU on the slot, BSD if a dev runs this on macOS)
  sed -i.bak "$1" "$2" && rm -f "$2.bak"
}

apply_mode() {
  [ -n "$DEST" ]     || die "--apply needs --dest"
  [ -n "$INCOMING" ] || die "--apply needs --incoming"
  [ -n "$COMMIT" ]   || die "--apply needs --commit"
  [ -d "$DEST" ]     || die "destination $DEST does not exist"
  if [ ! -d "$INCOMING/base" ] || [ ! -d "$INCOMING/support" ]; then
    die "nothing staged under $INCOMING"
  fi

  local got_files got_digest
  got_files=$(_tree_files "$INCOMING")
  got_digest=$(_tree_digest "$INCOMING")
  [ "$got_files" = "$FILES" ] \
    || die "staged $got_files files, expected $FILES — the transfer is incomplete"
  [ "$got_digest" = "$DIGEST" ] \
    || die "staged tree sha256 $got_digest != $DIGEST — refusing a partial or altered tree"

  _docker_init

  # Parse the STAGED tree, not the destination: a fresh slot has no
  # support/compose.yaml yet, and the file about to be installed is the one
  # whose data dir and container the guards must describe.
  local compose="$INCOMING/support/compose.yaml"
  local CONF_DIR="$DEST/_conf"
  local data_name
  data_name=$(sed -n 's|.*\${CONF:-\./_conf}/\([^:]*\):/var/lib/postgresql.*|\1|p' "$compose" | head -1)
  [ -n "$data_name" ] \
    || die "cannot read the postgres data-dir name from $compose — refusing to guess where the live data is"
  PGDATA="$CONF_DIR/$data_name"

  CONTAINER=$(awk '
    /^[[:space:]]*container_name:/ { gsub(/^[[:space:]]*container_name:[[:space:]]*/, ""); name=$0 }
    /\/var\/lib\/postgresql/        { print name; exit }
  ' "$compose")
  [ -n "$CONTAINER" ] || die "cannot read the postgres container name from $compose"

  DB_NAME=$(sed -n 's|.*\${VERISIM_SUPPORT_DB:-\([a-zA-Z0-9_]*\)}.*|\1|p' "$compose" | head -1)
  DB_NAME=${DB_NAME:-support}
  DB_USER=$(sed -n 's|.*\${VERISIM_POSTGRES_USER:-\([a-zA-Z0-9_]*\)}.*|\1|p' "$compose" | head -1)
  DB_USER=${DB_USER:-verisim}

  # ---- guard 1: the live data dir must be where we think it is ------------
  if "${DOCKER[@]}" inspect "$CONTAINER" >/dev/null 2>&1; then
    local mount
    mount=$("${DOCKER[@]}" inspect -f \
      '{{range .Mounts}}{{if eq .Destination "/var/lib/postgresql"}}{{.Source}}{{end}}{{end}}' "$CONTAINER")
    if [ "$mount" != "$PGDATA" ]; then
      die "the running $CONTAINER bind-mounts '$mount', not '$PGDATA'.
       Refusing to start: that is how a slot boots a second, empty database.
       Either bring the stack down first (CONF unset) or point --dest at the
       directory it was actually created with."
    fi
    PRE_ROWS=$(_psql 'select count(*) from survey.surveys')
  fi

  # ---- guard 2: an existing data dir, and its PG_VERSION ------------------
  local pgver
  pgver=$(find "$PGDATA" -maxdepth 3 -name PG_VERSION -print -quit 2>/dev/null || true)
  if [ -z "$pgver" ]; then
    if [ -d "$PGDATA" ] && [ -n "$(ls -A "$PGDATA" 2>/dev/null)" ]; then
      if [ "$ALLOW_EMPTY_DB" = 1 ]; then
        warn "$PGDATA is non-empty but holds no PG_VERSION — booting an empty database (--allow-empty-db)"
      else
        die "$PGDATA exists and is not empty, but holds no PG_VERSION.
       That is either a data dir the stack cannot use, or the wrong directory.
       Pass --allow-empty-db only if a fresh database is what you want."
      fi
    else
      note "fresh slot: $PGDATA does not exist — the stack will initialise it"
    fi
  else
    say "data dir  $PGDATA (PG_VERSION $(cat "$pgver" 2>/dev/null))"
  fi

  # ---- guard 3: the build context must not swallow the data dir -----------
  local ignore="$DEST/.dockerignore"
  if [ ! -f "$ignore" ]; then
    cat > "$ignore" <<'EOF'
# Deployment-local: `context: ../` in support/compose.yaml is this whole
# directory, and _conf/ is the live PostgreSQL data dir (~5.5 GB). Keep it —
# and every staging/rollback artefact — out of the build context.
_conf/
.incoming/
.deploy-prev/
.deploy-slot-snapshot.env
README.snapshot.md
SNAPSHOT
EOF
    say "created   $ignore (keeps _conf/ out of the build context)"
  elif ! grep -qE '^_conf/?$' "$ignore"; then
    printf '\n# deploy-slot-snapshot.sh: `context: ../` is this whole directory, so the\n# live data dir must never enter the build context.\n_conf/\n' >> "$ignore"
    say "updated   $ignore (added _conf/)"
  fi

  # ---- backup, then swap the whole tree as a unit -------------------------
  local stamp
  stamp=$(date -u +%Y%m%dT%H%M%SZ)
  BACKUP_FILE=""
  if [ "$BACKUP" = 1 ] && { [ -d "$DEST/base" ] || [ -d "$DEST/support" ]; }; then
    local bdir=${BACKUP_DIR:-$BACKUP_DEFAULT}
    mkdir -p "$bdir"
    BACKUP_FILE="$bdir/$(basename "$DEST")-pre-$(printf '%s' "$COMMIT" | cut -c1-12)-$stamp.tar.gz"
    local -a items=(base support)
    if [ -f "$DEST/README.snapshot.md" ]; then items+=(README.snapshot.md); fi
    tar -czf "$BACKUP_FILE" -C "$DEST" "${items[@]}"
    say "backup    $BACKUP_FILE"
  fi

  # The rollback trap outlives apply_mode's frame (it runs at process exit), so
  # everything it reads is a global. Locals are gone by then.
  DEPLOY_PREV="$DEST/.deploy-prev"
  rm -rf "$DEPLOY_PREV"
  mkdir -p "$DEPLOY_PREV"

  PRESERVE=(support/.env)
  local p
  SWAPPED=0
  _restore() {
    local rc=$? pp
    if [ "$SWAPPED" = 1 ]; then
      printf '%s: rolling back to the previous tree\n' "$PROG" >&2
      rm -rf "$DEST/base" "$DEST/support"
      if [ -d "$DEPLOY_PREV/base" ]; then mv "$DEPLOY_PREV/base" "$DEST/base"; fi
      if [ -d "$DEPLOY_PREV/support" ]; then mv "$DEPLOY_PREV/support" "$DEST/support"; fi
      for pp in "${PRESERVE[@]}"; do
        if [ -e "$DEPLOY_PREV/.preserve/$pp" ]; then
          mkdir -p "$DEST/$(dirname "$pp")"
          mv "$DEPLOY_PREV/.preserve/$pp" "$DEST/$pp"
        fi
      done
      SWAPPED=0
    fi
    if [ -n "${INCOMING:-}" ] && [ -d "$INCOMING" ]; then rm -rf "$INCOMING"; fi
    rm -rf "$DEPLOY_PREV"
    exit "$rc"
  }
  # shellcheck disable=SC2064  # deliberately reads $DEPLOY_PREV/$DEST at exit time
  trap _restore EXIT

  # Deployment-local files stay beside the parked tree, never inside it: a
  # `.preserve/support/` that shadows the real `support/` would make the swap
  # move the tree into itself.
  for p in "${PRESERVE[@]}"; do
    if [ -e "$DEST/$p" ]; then
      mkdir -p "$DEPLOY_PREV/.preserve/$(dirname "$p")"
      mv "$DEST/$p" "$DEPLOY_PREV/.preserve/$p"
      say "preserved $p"
    fi
  done
  if [ -d "$DEST/base" ]; then mv "$DEST/base" "$DEPLOY_PREV/base"; fi
  if [ -d "$DEST/support" ]; then mv "$DEST/support" "$DEPLOY_PREV/support"; fi
  mv "$INCOMING/base" "$DEST/base"
  mv "$INCOMING/support" "$DEST/support"
  for p in "${PRESERVE[@]}"; do
    if [ -e "$DEPLOY_PREV/.preserve/$p" ]; then
      # Copy, do not move: the parked copy is what a rollback restores.
      cp -p "$DEPLOY_PREV/.preserve/$p" "$DEST/$p"
    fi
  done
  SWAPPED=1
  say "swapped   $FILES files from $COMMIT"

  # ---- CONF, rendered, before anything is started ------------------------
  ENVFILE="$DEST/.deploy-slot-snapshot.env"
  : > "$ENVFILE"
  if [ -f "$DEST/support/.env" ]; then cat "$DEST/support/.env" >> "$ENVFILE"; fi
  printf 'CONF=%s\n' "$CONF_DIR" >> "$ENVFILE"

  local rendered
  rendered=$(cd "$DEST/support" && "${DOCKER[@]}" compose --env-file "$ENVFILE" -f compose.yaml config) \
    || die "docker compose config failed on the new tree"

  if ! printf '%s\n' "$rendered" | grep -qF "source: $PGDATA"; then
    die "the rendered compose file does not bind $PGDATA for postgres.
       CONF did not reach the compose file; starting it would boot an empty database."
  fi
  if printf '%s\n' "$rendered" | grep -Eq 'published: "?8502"?'; then
    if [ "$ALLOW_8502" = 1 ]; then
      warn "the stack publishes host port 8502 — that is gas-station's dev UI default"
    else
      die "the stack publishes host port 8502, which is gas-station's dev UI default
       (grocery is 8501, support is 8503). Pass --allow-port-8502 if gas-station is
       genuinely not running on this host."
    fi
  fi
  say "rendered  postgres <- $PGDATA"

  # The swap installs a NEW inode for every file, and a single-file bind mount
  # (`./config.yaml:/config/config.yaml`) keeps pointing at the old, deleted
  # one. compose only recreates a container when it thinks the service changed,
  # so a config file that changed in the repo could otherwise be ignored by a
  # container that keeps reporting healthy. Recreate exactly the services that
  # bind-mount something inside the snapshot.
  local mount_services
  mount_services=$(printf '%s\n' "$rendered" | awk -v root="$DEST/support/" '
    /^  [a-zA-Z0-9_.-]+:$/ { svc=$1; sub(":$", "", svc) }
    $1 == "source:" && index($2, root) == 1 { print svc }
  ' | sort -u)

  # ---- build + start ------------------------------------------------------
  if [ "$BUILD" = 1 ]; then
    note "docker compose up -d --build"
    ( cd "$DEST/support" && "${DOCKER[@]}" compose --env-file "$ENVFILE" -f compose.yaml up -d --build ) \
      || die "docker compose up failed — the previous tree is being restored"
    SWAPPED=0   # the tree is coherent and built; no rollback past this point

    while IFS= read -r svc; do
      [ -n "$svc" ] || continue
      note "recreating $svc (it bind-mounts a file inside the snapshot)"
      ( cd "$DEST/support" && "${DOCKER[@]}" compose --env-file "$ENVFILE" -f compose.yaml \
          up -d --build --force-recreate --no-deps "$svc" ) \
        || die "could not recreate $svc against the new tree"
    done <<< "$mount_services"

    if [ "$WAIT" = 1 ]; then _wait_healthy; fi

    ( cd "$DEST/support" && "${DOCKER[@]}" compose --env-file "$ENVFILE" -f compose.yaml ps ) || true

    # ---- the data is still the data -------------------------------------
    local post_rows
    post_rows=$(_psql 'select count(*) from survey.surveys')
    if [ -n "$PRE_ROWS" ] && [ -n "$post_rows" ]; then
      say "surveys   $PRE_ROWS -> $post_rows"
      if [ "$post_rows" -lt "$PRE_ROWS" ]; then
        printf '%s: error: survey.surveys went from %s to %s rows — the slot is reading a different database\n' \
          "$PROG" "$PRE_ROWS" "$post_rows" >&2
        exit 1
      fi
    elif [ -z "$post_rows" ]; then
      warn "could not read survey.surveys after the rebuild — check the database by hand"
    fi
  else
    SWAPPED=0
    note "--no-build: the tree is in place; the running stack was not touched"
    note "start it with: cd $DEST/support && CONF=$CONF_DIR docker compose up -d --build"
  fi

  rm -rf "$DEPLOY_PREV"
  rm -rf "$INCOMING"

  # ---- provenance ---------------------------------------------------------
  STAMP=$stamp
  {
    printf 'commit=%s\n' "$COMMIT"
    printf 'deployed_at=%s\n' "$stamp"
    printf 'files=%s\n' "$FILES"
    printf 'tree_sha256=%s\n' "$DIGEST"
    printf 'source=%s\n' "$SOURCE"
    printf 'data_dir=%s\n' "$PGDATA"
    printf 'backup=%s\n' "${BACKUP_FILE:-}"
  } > "$DEST/SNAPSHOT"
  _write_readme
  rm -f "$ENVFILE"

  note "done: $DEST is $COMMIT ($FILES files, sha256 $DIGEST)"
}

# --------------------------------------------------------------------------
parse_args "$@"

if [ "$APPLY" = 1 ]; then
  apply_mode
  exit 0
fi

if [ -z "$SLOT" ] || [ -z "$REF" ]; then
  usage >&2
  die "missing <slot> and/or <ref>"
fi

if [ "$SLOT" != local ]; then
  ssh -o BatchMode=yes -o ConnectTimeout=10 "${SSH_OPTS[@]}" "$SLOT" true 2>/dev/null \
    || die "cannot ssh to slot '$SLOT' (BatchMode, 10 s timeout)"
fi

driver_mode
