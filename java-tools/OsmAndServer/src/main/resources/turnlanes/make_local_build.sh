#!/bin/bash
# Makes a "Local build" for /admin/turn-lanes (Create Run → Build: Local build) of an android branch.
# Written by the server (TurnLanesBuilds) into its turn-lanes folder; changes to this copy are overwritten.
#
#   ./make_local_build.sh <branch|commit> [id]
#
# id defaults to the branch name with '/' → '_' (only A-Z a-z 0-9 . _ - are allowed); the same id is rebuilt in place.
# Result: .builds/<id>/lib (OsmAnd-java + OsmAnd-shared of the branch with their runtime deps) and build.json without url.
#
# The android checkout itself is not touched: the branch is checked out in a sparse worktree .src/android
# (OsmAnd-java, OsmAnd-shared only) and built there, so a running server is not disturbed.
# routing.xml and the other resources come from the resources checkout as it is now (its branch goes to build.json).
# OSMAND_ROOT: the folder with the android, resources and tools checkouts.

set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="${OSMAND_ROOT:-@OSMAND_ROOT@}"
ANDROID="$ROOT/android"
RESOURCES="$ROOT/resources"
TOOLS="$ROOT/tools/java-tools"
SRC="$HERE/.src"
WT="$SRC/android"
BUILDS="$HERE/.builds"

[ $# -ge 1 ] || { sed -n 2,14p "$0"; exit 1; }
for d in "$ANDROID/.git" "$RESOURCES/.git" "$TOOLS/gradlew"; do
	[ -e "$d" ] || { echo "No $d: set OSMAND_ROOT to the folder with android, resources and tools" >&2; exit 1; }
done
REF="$1"
ID="${2:-${REF//\//_}}"

if ! [[ "$ID" =~ ^[A-Za-z0-9._-]+$ ]]; then
	echo "Bad id '$ID': only A-Z a-z 0-9 . _ -" >&2; exit 1
fi
if [[ "$ID" == runner || "$ID" == main || "$ID" == test || "$ID" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]]; then
	echo "Id '$ID' is taken by night builds, give another one as the 2nd argument" >&2; exit 1
fi
if [ -f "$BUILDS/$ID/build.json" ] && grep -q '"url"' "$BUILDS/$ID/build.json"; then
	echo "$BUILDS/$ID is a downloaded night build, give another id" >&2; exit 1
fi

# branch → commit: the local branch if there is one, else origin/<branch>, else any revision
git -C "$ANDROID" fetch -q origin "$REF" 2> /dev/null || true
if git -C "$ANDROID" rev-parse -q --verify "refs/heads/$REF^{commit}" > /dev/null; then
	RESOLVED="$REF"
elif git -C "$ANDROID" rev-parse -q --verify "refs/remotes/origin/$REF^{commit}" > /dev/null; then
	RESOLVED="origin/$REF"
elif git -C "$ANDROID" rev-parse -q --verify "$REF^{commit}" > /dev/null; then
	RESOLVED="$REF"
else
	echo "No branch or commit '$REF' in $ANDROID" >&2; exit 1
fi
COMMIT=$(git -C "$ANDROID" rev-parse --short=11 "$RESOLVED^{commit}")
echo "android: $RESOLVED → $COMMIT $(git -C "$ANDROID" log -1 --format='%cd %s' --date=short "$COMMIT")"

# sparse worktree, switched to the commit
mkdir -p "$SRC"
if [ ! -e "$WT/.git" ]; then
	git -C "$ANDROID" worktree prune
	git -C "$ANDROID" worktree add -q --no-checkout --detach "$WT" "$COMMIT"
	git -C "$WT" sparse-checkout set --cone OsmAnd-java OsmAnd-shared
fi
git -C "$WT" checkout -q -f --detach "$COMMIT"

# OsmAnd-java copies ../../resources into its jar (routing.xml among them)
ln -sfn "$RESOURCES" "$SRC/resources"
RES_INFO="$(git -C "$RESOURCES" rev-parse --abbrev-ref HEAD) $(git -C "$RESOURCES" rev-parse --short=10 HEAD)"
[ -z "$(git -C "$RESOURCES" status --porcelain -- routing)" ] || RES_INFO="$RES_INFO +local changes in routing/"

# a gradle project of the two modules, set up like tools/java-tools
G="$SRC/gradle"
mkdir -p "$G"
cp "$TOOLS/gradle.properties" "$G/"
cat > "$G/settings.gradle" << EOF
include ':OsmAnd-java'
project(':OsmAnd-java').projectDir = new File('$WT/OsmAnd-java')
gradle.ext.java_shared_conf = 'jvmPublicConfig'
include ':OsmAnd-shared'
project(':OsmAnd-shared').projectDir = new File('$WT/OsmAnd-shared')
project(':OsmAnd-shared').buildFileName = 'jvm.build.gradle'
EOF
cp "$TOOLS/build.gradle" "$G/build.gradle"
cat >> "$G/build.gradle" << 'EOF'

// make_local_build.sh: the jar with everything it runs on
project(':OsmAnd-java') {
	afterEvaluate {
		tasks.register('localBuildLib', Copy) {
			from tasks.named('jar')
			from configurations.runtimeClasspath
			into project.property('libDir')
		}
	}
}
EOF

# built aside: the server lists a folder of .builds as soon as it has lib/ and build.json
LIB="$SRC/lib"
rm -rf "$LIB"
echo "Building..."
"$TOOLS/gradlew" -p "$G" --console=plain -q -PlibDir="$LIB" :OsmAnd-java:localBuildLib

NOW=$(($(date +%s) * 1000))
SIZE=$(du -sk "$LIB" | cut -f1)
mkdir -p "$BUILDS"
rm -rf "${BUILDS:?}/$ID"
mkdir "$BUILDS/$ID"
mv "$LIB" "$BUILDS/$ID/lib"
cat > "$BUILDS/$ID/build.json" << EOF
{
  "id": "$ID",
  "source": "android $REF $COMMIT, resources $RES_INFO, built $(date '+%Y-%m-%d %H:%M')",
  "size": $((SIZE * 1024)),
  "fetched": $NOW,
  "used": $NOW
}
EOF
echo "Done: $BUILDS/$ID ($(ls "$BUILDS/$ID/lib" | wc -l | tr -d ' ') jars). Create Run → Local build → $ID"
