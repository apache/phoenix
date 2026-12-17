#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Fail-closed template renderer that transforms conf/*.tmpl templates into the active configuration
# for a single instance before any daemon starts.
#
# Validation fails closed on any error so a misconfigured instance cannot start with unintended
# default settings:
#   1. Placeholders must take the form ${NAME} where NAME starts with PX_, and values are read only
#      from the exported environment.
#   2. Referencing an unset or empty variable immediately aborts rendering and reports the
#      offending variable name, the template path, and the line number.
#   3. Any residual ${ or $PX_ token remaining in the rendered text aborts the operation, catching
#      environment values that inject unexpanded placeholders of their own.
#   4. A failed rendering pass writes no destination files: every output file is staged in a
#      temporary directory first and moved into place only after all templates render cleanly.
#
# Configuration overlays are applied through --overlay DIR, which renders every DIR/*.tmpl template
# after the base template set under the same validation rules. The flag is repeatable. The overlay
# directories apply in the order of the command line, so a later directory wins over an earlier one
# for each property name. When an overlay targets a Hadoop XML configuration file (NAME.xml), its
# rendered output merges into the base file of the same name. Each <property> element replaces the
# base property with a matching <name>, or the renderer inserts it before </configuration>. Other
# base properties stay. Any non-XML overlay output replaces the base file of the same name, and an
# overlay with no matching base file adds a new file. Plug-in configuration overlays (see
# docs/PLUGINS.md, section "conf-overlay") merge through this flag, and the container entrypoint
# passes PX_CONF_OVERLAY_DIR last whenever it is set.
#
# A file from outside the image joins the configuration through --include PATH. After every
# overlay, the renderer adds one XInclude element for PATH before </configuration> of the rendered
# file with the same base name. The renderer never reads PATH. Hadoop parses the included file in
# place when it loads the configuration, so its properties override every earlier property that is
# not final. A missing file fails that parse, so the configuration fails closed. The flag is
# repeatable.

IMG_HOME="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=SCRIPTDIR/lib/image.sh
. "$IMG_HOME/lib/image.sh"

set -euo pipefail

RENDER_OUT=""
RENDER_OVERLAY_DIRS=()
RENDER_TEMPLATES=()
RENDER_OVERLAYS=()
RENDER_INCLUDES=()
RENDER_TMP=""
# These globals hold the expanded text produced by render_line or the diagnostic reason if the
# line was rejected.
RENDER_LINE=""
RENDER_ERR=""
# The opening delimiter of a placeholder is stored in a variable so that pattern matching quotes
# it consistently across every Bash release since 3.2.
RENDER_OPEN="\${"

# The grammar of an include path. The path goes into an XML attribute, so it holds no quote, no
# ampersand and no angle bracket.
RENDER_INCLUDE_RE='^/[A-Za-z0-9._/-]+\.xml$'

## @description  Prints the command-line usage and help documentation for the renderer.
## @return       Writes the help text to standard output and exits with status 0.
usage() {
  cat <<'EOF'
Usage: render.sh -o DIR [--overlay DIR]... [--include PATH]... TEMPLATE...

Renders each TEMPLATE (a NAME.tmpl file) into DIR/NAME. A placeholder is
${PX_NAME}; an unset or empty variable, a placeholder outside the PX_*
namespace, or a ${ left in the output aborts the render, and then no file
is written.

Options:
  -o, --output DIR   the directory that receives the rendered files
  --overlay DIR      render DIR/*.tmpl after the templates. A NAME.xml merges
                     its properties into the base file, and another file of
                     the same name replaces the base file. Repeat the option
                     to apply more directories in order
  --include PATH     after the overlays, add an XInclude element for the
                     absolute PATH of a NAME.xml file to the rendered NAME.xml.
                     The renderer never reads PATH. Repeat the option to
                     include more files
  -h, --help         show this text

Exit codes: 0 rendered, 1 a file could not be written, 2 usage, an unset
variable or a placeholder that remains.
EOF
}

## @description  Expands placeholders on a line from left to right without rescanning any value.
## @return       Sets RENDER_LINE, or RENDER_ERR on rejection. Returns 0, or 2 if a placeholder
##               is not in PX_*, is unclosed, or references an unset or empty variable.
render_line() {
  local rest=$1 out="" before name value
  RENDER_ERR=""
  while :; do
    case "$rest" in
    *"$RENDER_OPEN"*) ;;
    *)
      RENDER_LINE="$out$rest"
      return 0
      ;;
    esac
    before=${rest%%"$RENDER_OPEN"*}
    rest=${rest#*"$RENDER_OPEN"}
    out=$out$before
    case "$rest" in
    *'}'*) ;;
    *)
      RENDER_ERR="a placeholder is not closed"
      return "$IMG_EXIT_USAGE"
      ;;
    esac
    name=${rest%%'}'*}
    rest=${rest#*'}'}
    if ! [[ $name =~ $IMG_RE_PX_NAME ]]; then
      RENDER_ERR="\${$name} is not a PX_* placeholder"
      return "$IMG_EXIT_USAGE"
    fi
    value="$(img_var "$name")"
    if [ -z "$value" ]; then
      RENDER_ERR="$name is unset or empty"
      return "$IMG_EXIT_USAGE"
    fi
    out="$out$value"
  done
}

## @description  Renders a single template file from the given template path to the output path.
## @return       Returns 0 on success, 1 if the output file cannot be written, or 2 if a
##               placeholder is rejected or remains unexpanded in the output.
render_file() {
  local template=$1 out=$2 line lineno=0 hit
  : >"$out" || return "$IMG_EXIT_FAIL"
  while IFS= read -r line || [ -n "$line" ]; do
    lineno=$((lineno + 1))
    if ! render_line "$line"; then
      img_error "$template:$lineno: $RENDER_ERR. Nothing was rendered"
      return "$IMG_EXIT_USAGE"
    fi
    printf '%s\n' "$RENDER_LINE" >>"$out" || return "$IMG_EXIT_FAIL"
  done <"$template"
  hit="$(grep -n -F -e "$RENDER_OPEN" -e "\$PX_" "$out" | head -n 1 || true)"
  if [ -n "$hit" ]; then
    img_error "$template: a placeholder remains in the output at line ${hit%%:*}:" \
      "${hit#*:}. Nothing was rendered"
    return "$IMG_EXIT_USAGE"
  fi
  return 0
}

## @description  Merges the <property> elements of a rendered XML overlay (base, overlay) into the
##               rendered base file in place, replacing any property with a matching <name>.
## @return       Returns 0 on success, 1 if writing fails, or 2 if the base lacks </configuration>.
render_merge() {
  local base=$1 overlay=$2 status=0
  # Each property block spans from the line opening <property> to the line closing </property>, so
  # both single-line and multi-line property definitions are captured.
  # Text inside an XML comment is not a property. The merge tests a copy of each line without its
  # comment text, and an open comment continues on the next lines. The name check of the entry
  # point reads names with the same rule, so a name that the check ignores never replaces a
  # property. The merged overlay blocks keep no comment text, so the output never holds a part of
  # an overlay comment.
  awk '
    function block_name(text) {
      if (match(text, /<name>[^<]*<\/name>/)) return substr(text, RSTART + 6, RLENGTH - 13)
      return ""
    }
    function strip(text,    out, at) {
      out = ""
      while (text != "") {
        if (incom) {
          at = index(text, "-->")
          if (!at) return out
          text = substr(text, at + 3)
          incom = 0
        } else {
          at = index(text, "<!--")
          if (!at) return out text
          out = out substr(text, 1, at - 1)
          text = substr(text, at + 4)
          incom = 1
        }
      }
      return out
    }
    FNR == 1 { incom = 0 }
    { line = $0; probe = strip(line) }
    !inb && index(probe, "<property>") { inb = 1; text = ""; names = "" }
    inb {
      text = text (FILENAME == ARGV[1] ? probe : line) "\n"
      names = names probe "\n"
      if (!index(probe, "</property>")) next
      inb = 0
      name = block_name(names)
      if (FILENAME == ARGV[1]) { over[++n] = text; mine[name] = 1; next }
      if (!(name in mine)) printf "%s", text
      next
    }
    FILENAME == ARGV[1] { next }
    index(probe, "</configuration>") { for (i = 1; i <= n; i++) printf "%s", over[i]; done = 1 }
    { print line }
    END { if (!done) exit 2 }
  ' "$overlay" "$base" >"$base.merged" || status=$?
  if [ "$status" != 0 ]; then
    rm -f "$base.merged"
    [ "$status" = 2 ] || return "$IMG_EXIT_FAIL"
    img_error "$base holds no </configuration>, so the overlay $overlay cannot merge"
    return "$IMG_EXIT_USAGE"
  fi
  mv -f "$base.merged" "$base" || return "$IMG_EXIT_FAIL"
}

## @description  Adds an XInclude element for a path (base, path) to the rendered XML file base,
##               directly before the last </configuration> line.
## @return       Returns 0 on success, 1 if writing fails, or 2 if the base lacks </configuration>.
render_include() {
  local base=$1 status=0
  awk -v line="  <xi:include xmlns:xi=\"http://www.w3.org/2001/XInclude\" href=\"$2\"/>" '
    { text[NR] = $0 }
    index($0, "</configuration>") { last = NR }
    END {
      if (!last) exit 2
      for (i = 1; i <= NR; i++) {
        if (i == last) print line
        print text[i]
      }
    }
  ' "$base" >"$base.included" || status=$?
  if [ "$status" != 0 ]; then
    rm -f "$base.included"
    [ "$status" = 2 ] || return "$IMG_EXIT_FAIL"
    img_error "${base##*/} holds no </configuration>, so the include $2 cannot join it"
    return "$IMG_EXIT_USAGE"
  fi
  mv -f "$base.included" "$base" || return "$IMG_EXIT_FAIL"
}

while [ "$#" -gt 0 ]; do
  case "$1" in
  -h | --help)
    usage
    exit 0
    ;;
  -o | --output)
    [ "$#" -ge 2 ] || img_die "$IMG_EXIT_USAGE" "$1 needs a directory"
    RENDER_OUT=$2
    shift
    ;;
  --overlay)
    [ "$#" -ge 2 ] || img_die "$IMG_EXIT_USAGE" "$1 needs a directory"
    RENDER_OVERLAY_DIRS+=("$2")
    shift
    ;;
  --include)
    [ "$#" -ge 2 ] || img_die "$IMG_EXIT_USAGE" "$1 needs a path"
    [[ $2 =~ $RENDER_INCLUDE_RE ]] || img_die "$IMG_EXIT_USAGE" "$1 needs the absolute path of" \
      "a NAME.xml file, with letters, digits and . _ / - only"
    RENDER_INCLUDES+=("$2")
    shift
    ;;
  -*) img_die "$IMG_EXIT_USAGE" "unknown option: $1" ;;
  *) RENDER_TEMPLATES+=("$1") ;;
  esac
  shift
done

[ -n "$RENDER_OUT" ] || img_die "$IMG_EXIT_USAGE" "name the output directory with -o"
for dir in ${RENDER_OVERLAY_DIRS[@]+"${RENDER_OVERLAY_DIRS[@]}"}; do
  [ -d "$dir" ] || img_die "$IMG_EXIT_USAGE" "the overlay directory $dir does not exist"
  for overlay in "$dir"/*.tmpl; do
    if [ -f "$overlay" ]; then
      RENDER_OVERLAYS+=("$overlay")
    fi
  done
done
[ "${#RENDER_TEMPLATES[@]}" -gt 0 ] || img_die "$IMG_EXIT_USAGE" "name one template or more"
for template in "${RENDER_TEMPLATES[@]}" ${RENDER_OVERLAYS[@]+"${RENDER_OVERLAYS[@]}"}; do
  case "$template" in
  *.tmpl) ;;
  *) img_die "$IMG_EXIT_USAGE" "$template is not a .tmpl file" ;;
  esac
  [ -f "$template" ] || img_die "$IMG_EXIT_USAGE" "the template $template does not exist"
done

# Remove the temporary staging directory on any script exit so a failed render leaves no partial
# output behind.
trap '[ -z "$RENDER_TMP" ] || rm -rf "$RENDER_TMP"' EXIT
RENDER_TMP="$(mktemp -d "${TMPDIR:-/tmp}/px-render.XXXXXX")" ||
  img_die "$IMG_EXIT_FAIL" "cannot make a temporary directory"

# Render all base templates first, then render each overlay template into an isolated staging
# subdirectory before merging, replacing, or adding its output in the temporary directory so that
# an overlay failure also leaves the destination directory untouched. The overlays apply one at a
# time in the order of their directories, so two directories can hold the same file name.
for template in "${RENDER_TEMPLATES[@]}"; do
  name=${template##*/}
  name=${name%.tmpl}
  render_file "$template" "$RENDER_TMP/$name" || exit $?
done
mkdir -p "$RENDER_TMP/.overlay" || img_die "$IMG_EXIT_FAIL" "cannot make $RENDER_TMP/.overlay"
for template in ${RENDER_OVERLAYS[@]+"${RENDER_OVERLAYS[@]}"}; do
  name=${template##*/}
  name=${name%.tmpl}
  render_file "$template" "$RENDER_TMP/.overlay/$name" || exit $?
  case "$name" in
  *.xml)
    if [ -f "$RENDER_TMP/$name" ]; then
      render_merge "$RENDER_TMP/$name" "$RENDER_TMP/.overlay/$name" || exit $?
      continue
    fi
    ;;
  esac
  mv -f "$RENDER_TMP/.overlay/$name" "$RENDER_TMP/$name" ||
    img_die "$IMG_EXIT_FAIL" "cannot place the overlay output $name"
done
rm -rf "$RENDER_TMP/.overlay"
for include in ${RENDER_INCLUDES[@]+"${RENDER_INCLUDES[@]}"}; do
  name=${include##*/}
  [ -f "$RENDER_TMP/$name" ] ||
    img_die "$IMG_EXIT_USAGE" "the include $include has no rendered $name to join"
  render_include "$RENDER_TMP/$name" "$include" || exit $?
done

mkdir -p "$RENDER_OUT" || img_die "$IMG_EXIT_FAIL" "cannot make $RENDER_OUT"
for rendered in "$RENDER_TMP"/*; do
  mv -f "$rendered" "$RENDER_OUT/" ||
    img_die "$IMG_EXIT_FAIL" "cannot move ${rendered##*/} into $RENDER_OUT"
  img_debug "rendered $RENDER_OUT/${rendered##*/}"
done
exit 0
