#!/usr/bin/env bash
# Download the NOAA NCEI Great Lakes bathymetry (resumable, size-checked).
#
#   download_great_lakes.sh [-o DIR] [-j JOBS] [--no-contours] [--dry-run]
#
# -o DIR           target directory, default .; the sources go to DIR/grids/<lake>_lld/ and DIR/contours/<lake>/
# -j JOBS          lakes downloaded at a time, default 4
# --no-contours    skip the charted contours of Erie, Michigan, Huron and Ontario; the default CONTOURS=grid build
#                  traces every lake from its 3 arc-second grid and does not need them
# --dry-run        print the URLs and exit
# LAKES            space-separated subset, default "superior michigan huron erie ontario"
#
# The five grids are <lake>_lld.geotiff.tar.gz, each with <lake>_lld/<lake>_lld.tif (NAD83, 3 arc seconds,
# Float32, positive land heights). The charted contours are shapefiles with the depth in metres in DEPTH.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
source "$HERE/depth_cpu.sh"

OUT=.; JOBS=4; DO_CONTOURS=1; DRY=0
while [ $# -gt 0 ]; do
	case "$1" in
		-o) OUT=$2; shift 2 ;;
		-j) JOBS=$2; shift 2 ;;
		--no-contours) DO_CONTOURS=0; shift ;;
		--dry-run) DRY=1; shift ;;
		-h|--help) sed -n '2,14p' "$0"; exit 0 ;;
		*) echo "Unknown option $1" >&2; exit 1 ;;
	esac
done
JOBS=$(depth_cpu_clamp "$JOBS")
depth_cpu_apply

read -ra LAKE_LIST <<< "${LAKES:-superior michigan huron erie ontario}"
[ ${#LAKE_LIST[@]} -gt 0 ] || { echo "No lakes selected" >&2; exit 1; }

BASE=https://www.ngdc.noaa.gov/mgg/greatlakes
lake_title() {
	case "$1" in
		superior) echo Superior ;;
		michigan) echo Michigan ;;
		huron) echo Huron ;;
		erie) echo Erie ;;
		ontario) echo Ontario ;;
		*) echo "" ;;
	esac
}
grid_url() { echo "$BASE/$1/data/geotiff/$1_lld.geotiff.tar.gz"; }
contour_url() {
	local lake=$1 title
	title=$(lake_title "$lake")
	[ -n "$title" ] || return 1
	echo "$BASE/$lake/data/shapefiles/Lake_${title}_Contours.zip"
}

if [ "$DRY" -eq 1 ]; then
	echo "great_lakes: ${#LAKE_LIST[@]} lakes, grids and contours"
	for lake in "${LAKE_LIST[@]}"; do
		echo "grid     $lake  $(grid_url "$lake")"
		if [ "$DO_CONTOURS" -eq 1 ] && [ -n "$(lake_title "$lake")" ] && [ "$lake" != superior ]; then
			echo "contours $lake  $(contour_url "$lake")"
		fi
	done
	exit 0
fi

mkdir -p "$OUT/grids" "$OUT/contours"

remote_size() {
	curl -sIL --connect-timeout 10 --max-time 120 "$1" |
		awk 'tolower($1)=="content-length:"{v=$2} /^HTTP/{c=$2} END{gsub("\r","",v); print (c==200 ? v+0 : 0)}'
}
local_size() { if [ -f "$1" ]; then wc -c < "$1" | tr -d ' '; else echo 0; fi; }

# fetch URL FILE : resumable download with a size check; FILE is complete only after the final rename.
fetch() {
	local url=$1 file=$2 want have attempt
	want=$(remote_size "$url")
	if [ "$want" -le 0 ]; then
		echo "FAILED (no size) $url" >&2
		return 1
	fi
	if [ "$(local_size "$file")" -eq "$want" ]; then
		echo "ok $(basename "$file")"
		return 0
	fi
	mkdir -p "$(dirname "$file")"
	for attempt in $(seq 1 50); do
		have=$(local_size "$file.part")
		if [ "$have" -eq "$want" ]; then
			mv "$file.part" "$file"
			echo "downloaded $(basename "$file") ($want bytes)"
			return 0
		fi
		if [ "$have" -gt "$want" ]; then
			rm -f "$file.part"
		fi
		curl -fsSL --retry 5 --retry-delay 5 -C - -o "$file.part" "$url" || sleep 5
	done
	echo "FAILED after retries $url" >&2
	return 1
}

download_lake() {
	local lake=$1 title tif tar zip shp
	title=$(lake_title "$lake")
	[ -n "$title" ] || { echo "Unknown lake $lake" >&2; return 1; }
	tif="$OUT/grids/${lake}_lld/${lake}_lld.tif"
	if [ -f "$tif" ]; then
		echo "ok ${lake}_lld.tif"
	else
		tar="$OUT/grids/${lake}_lld.geotiff.tar.gz"
		fetch "$(grid_url "$lake")" "$tar" || return 1
		tar -xzf "$tar" -C "$OUT/grids" || { echo "FAILED to unpack $tar" >&2; return 1; }
		rm -f "$tar"
		[ -f "$tif" ] || { echo "FAILED: $tif not found after unpacking" >&2; return 1; }
		echo "unpacked ${lake}_lld.tif"
	fi
	if [ "$DO_CONTOURS" -eq 1 ] && [ "$lake" != superior ]; then
		shp=$(find "$OUT/contours/$lake" -name '*.shp' -print -quit 2>/dev/null || true)
		if [ -n "$shp" ]; then
			echo "ok $(basename "$shp")"
		else
			zip="$OUT/contours/Lake_${title}_Contours.zip"
			fetch "$(contour_url "$lake")" "$zip" || return 1
			mkdir -p "$OUT/contours/$lake"
			unzip -ojq "$zip" -d "$OUT/contours/$lake" || { echo "FAILED to unpack $zip" >&2; return 1; }
			rm -f "$zip"
			shp=$(find "$OUT/contours/$lake" -name '*.shp' -print -quit)
			[ -n "$shp" ] || { echo "FAILED: no shapefile after unpacking $lake contours" >&2; return 1; }
			echo "unpacked $(basename "$shp")"
		fi
	fi
}

pids=(); rc=0
for lake in "${LAKE_LIST[@]}"; do
	download_lake "$lake" &
	pids+=($!)
	if [ ${#pids[@]} -ge "$JOBS" ]; then
		for pid in "${pids[@]}"; do wait "$pid" || rc=1; done
		pids=()
	fi
done
for pid in "${pids[@]}"; do wait "$pid" || rc=1; done
[ "$rc" -eq 0 ] || { echo "FAILED: some Great Lakes sources were not downloaded" >&2; exit 1; }
echo "Great Lakes sources: $OUT"
