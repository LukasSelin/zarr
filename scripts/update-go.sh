#!/usr/bin/env bash
# update-go.sh does the part of keeping each module current that Dependabot
# cannot, so that govulncheck passes on what Dependabot opens:
#
#   - The toolchain line goes to the newest patch release of the Go minor it
#     names: go1.26.11 to go1.26.12, never to go1.27, which is a decision
#     rather than an update. Dependabot does not touch the line
#     (dependabot/dependabot-core#9527). govulncheck reports the standard
#     library of the Go that line names, so a Go patch release that fixes
#     the standard library fails the scan on every pull request until the
#     line moves.
#   - A requirement in which govulncheck finds a vulnerability the module's
#     code calls goes to the version that fixes it. Dependabot raises what a
#     module requires directly. A fix in a module required only indirectly,
#     golang.org/x/net under the cloud SDKs, waits for the SDK to require it,
#     and the scan fails until it does.
#
# Each module is tidied before it is scanned and again after it changes, in
# the order given: MODULES in the Makefile, each after the modules it
# replaces, so pycompare is scanned on the s3 and zstd this has just
# raised. With no change to make, this is `make tidy`. What govulncheck
# still finds afterwards has no fix, or its fix needs a new Go minor; this
# says which, and `make vuln` still fails on it.
#
#   scripts/update-go.sh            every module
#   scripts/update-go.sh gcs        one
#
# Each change is printed, and if UPDATE_GO_SUMMARY names a file, added to it
# as a line, for a commit message. It needs jq, which GitHub's runners have.
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
modules=("$@")
if [ ${#modules[@]} -eq 0 ]; then
	modules=(. s3 gcs azblob zstd geodb pycompare)
fi
summary=${UPDATE_GO_SUMMARY:-/dev/null}

note() {
	echo "$*"
	echo "- $*" >>"$summary"
}

# newer A B: whether version A is newer than version B.
newer() {
	[ "$1" != "$2" ] && [ "$(printf '%s\n%s\n' "$1" "$2" | sort -V | tail -1)" = "$1" ]
}

bin=$(mktemp -d)
trap 'rm -rf "$bin"' EXIT
# Built for this machine, as in vuln.sh.
GOBIN=$bin GOOS=$(go env GOHOSTOS) GOARCH=$(go env GOHOSTARCH) GOTOOLCHAIN=auto \
	go install golang.org/x/vuln/cmd/govulncheck@latest

# Every Go release is published as a module of this name, one version for
# each platform: v0.0.1-go1.26.12.linux-amd64 and so on.
releases=$(go list -m -versions golang.org/toolchain | tr ' ' '\n' |
	sed -n 's/^v0\.0\.1-\(go[0-9]*\.[0-9]*\.[0-9]*\)\.linux-amd64$/\1/p')

# called M GO: module, fixed version and ID of each vulnerability that
# module M's code calls, scanned on GO, one tab-separated line each. These
# are the findings that fail govulncheck; one in a package that is only
# imported, or a module that is only required, does not.
called() {
	(cd "$root/$1" && GOTOOLCHAIN=$2 "$bin/govulncheck" -format json ./...) |
		jq -r 'select(.finding) | .finding | select(.trace[0].function)
			| [.trace[0].module, (.fixed_version // ""), .osv] | @tsv' |
		sort -u
}

for m in "${modules[@]}"; do
	dir=$root/$m
	have=$(awk '$1 == "toolchain" { print $2 }' "$dir/go.mod")
	if [ -z "$have" ]; then
		echo "$m/go.mod has no toolchain line: name the Go it builds with" >&2
		exit 1
	fi

	minor=${have%.*}
	want=$(grep -E "^${minor//./\\.}\.[0-9]+$" <<<"$releases" | sort -V | tail -1 || true)
	if [ -n "$want" ] && newer "$want" "$have"; then
		(cd "$dir" && go mod edit -toolchain="$want")
		note "$m: toolchain $have to $want"
	else
		want=$have
	fi

	(cd "$dir" && GOTOOLCHAIN=$want go mod tidy)

	# A raised requirement can bring in another with a finding of its
	# own, so scan again after each round; three is more than has been
	# needed.
	for _ in 1 2 3; do
		raised=0
		# The newest fix for each module, with the IDs it fixes. The
		# standard library is the toolchain line's, done above, and this
		# repository's own modules are fixed here, not raised.
		fixes=$(called "$m" "$want" |
			awk -F'\t' '$2 != "" && $1 != "stdlib" && $1 != "toolchain" && $1 !~ /^github\.com\/LukasSelin\/zarr(\/|$)/' |
			sort -t$'\t' -k1,1 -k2,2V |
			awk -F'\t' '{ v[$1] = $2; ids[$1] = ids[$1] " " $3 } END { for (p in v) print p "\t" v[p] "\t" ids[p] }')
		while IFS=$'\t' read -r mod fixed ids; do
			[ -n "$mod" ] || continue
			cur=$(cd "$dir" && GOTOOLCHAIN=$want go list -m -f '{{.Version}}' "$mod")
			if newer "$fixed" "$cur"; then
				(cd "$dir" && GOTOOLCHAIN=$want go get "$mod@$fixed")
				note "$m: $mod $cur to $fixed, for$ids"
				raised=1
			fi
		done <<<"$fixes"
		[ "$raised" = 1 ] || break
		(cd "$dir" && GOTOOLCHAIN=$want go mod tidy)
	done

	left=$(called "$m" "$want")
	while IFS=$'\t' read -r mod fixed id; do
		[ -n "$mod" ] || continue
		if [ -z "$fixed" ]; then
			echo "$m: $id in $mod has no fix yet" >&2
		elif [ "$mod" = stdlib ]; then
			echo "$m: $id is fixed in Go ${fixed#v}, a newer minor than $want: that is for a person to choose" >&2
		else
			echo "$m: $id in $mod is fixed in $fixed, but raising it did not clear it" >&2
		fi
	done <<<"$left"
done
