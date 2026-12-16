#!/usr/bin/env bash
# Depth contours and depth points of one region from a depth grid, clipped by the OSM land mask, as .osm.gz and OBF.
#
#   build_depth_region.sh -D DATA_DIR -n REGION [-c MAP_CREATOR_DIR] [-k] [-j JOBS]
#   build_depth_region.sh -n NAME -b "W S E N" -i GRID -m LAND -o OUT_DIR [-l LEVELS] [-p TIERS] [-r CELL]
#                         [-u UPSAMPLE] [-s SMOOTH] [-d SMOOTH_FROM] [-a RESAMPLING] [-g MIN_RING_CELLS] [-S SIMPLIFY] [-t TILE]
#                         [-w OVERVIEW] [-x EXCLUDE [-X LAYER]] [-e ENC_DIR] [-F FILL] [-N NO_DETAILED]
#                         [-c MAP_CREATOR_DIR] [-k] [-j JOBS]
#
#   -D DATA_DIR  folder of download_all.sh: the grid is DATA_DIR/src/..., the land DATA_DIR/mask/land_polygons.gpkg,
#                the output DATA_DIR/build; -n then names a region below, which sets the rest
#   -i GRID      raster or VRT with elevation in metres, negative below sea level (GEBCO, EMODnet, CUDEM...);
#                a /vsicurl/ URL works and reads only the region; several comma-separated grids are laid over each
#                other in that order, a later one wins where it has data
#   -m LAND      land polygons (OGR source, e.g. land_polygons.gpkg from check_sources.sh)
#   -l LEVELS    contour depths in metres, default 2,5,10,20,30,50,100,200,500, then every 200 m to 6000 and every
#                500 m to 11000; "none" for a points-only region
#   -p TIERS     depth points: "SPACING:ZOOMS ...", e.g. "0.3:6-9 0.05:10-12 0.02:13-" - the average depth of every
#                SPACING degree cell, shown from ZOOMS; each tier is its own map section. Default none
#   -r CELL      working cell in degrees, default the grid's own
#   -u UPSAMPLE  cubic-spline upsampling factor before contouring, smooths the lines of a coarse grid (default 1)
#   -s SMOOTH    optional low-pass: average over SMOOTH x SMOOTH cells, then back (default 1 = off). When enabled,
#                every level uses the same smoothed grid, so neighbouring contours cannot cross at a change of grid
#   -d SMOOTH_FROM  deprecated compatibility option; smoothing applies to every level, not only deeper ones
#   -a RESAMPLING   gdalwarp resampling of the cut (default average); bilinear avoids the steps of a coarse grid;
#                   auto: every grid on its own, average when its cells are about the cell or finer, bilinear when coarser
#                   (EMODnet under a 20 m survey), then laid over each other
#                   (GEBCO) cut to a much finer cell
#   -g MIN_RING_CELLS  drop closed rings shorter than this many cells (default 0: keep every ring)
#   -S SIMPLIFY  simplification of grid contours and their depth areas in degrees (default 0: exact shared vertices)
#   -w OVERVIEW  "CELL:ZOOMS", e.g. "0.02:5-8": the levels of 200 m and deeper again from the grid averaged to CELL
#                degrees, as their own map section shown at ZOOMS - the main contours start at zoom 9. Default none
#   -x EXCLUDE   polygons (OGR source, layer -X or the first) where another region has better data: no contours,
#                points or depth areas there, the overview stays
#   -e ENC_DIR   S-57 ENC cells (NOAA ENC_ROOT): inside the approach and harbour cells (bands 4-6) the charted contours
#                and soundings (depth_enc_osm.py) replace the grid; soundings thinned as ENC_TIERS, the charted levels
#                with no contourtype (0.9, 3.6 m...) only from zoom 15, depth areas as the fill (depth_areas_osm.py)
#   -F FILL      depth areas (fill), for grids in chart datum: "GRID[,PLUS,MINUS]", elevation = GRID + PLUS - MINUS
#                brings a grid in a land datum to chart datum (NAP + NLGEO2018 - NLLAT2018 = LAT); the shifted grid
#                replaces GRID in -i, so the contours are in chart datum too. Only where the FILL grid has data,
#                the bands dries, 0-2, 2-5,
#                5-10 m come from the same rasters as the contours of those levels (smoothed from SMOOTH_FROM), so
#                their edges lie on the contours; depth_areas_osm.py --nested
#   -t TILE      split a region larger than TILE degrees into tiles built in parallel (JOBS at a time); with -c the
#                tiles' .osm.gz become one map section of contours, one of the overview and one per point tier
#                (generate-single-map) in
#                NAME.depth.obf, without -c they stay in OUT_DIR/NAME.tiles; env TILE_WITH=RASTER keeps only the tiles
#                touching one of that VRT's files; env BBOX="W S E N" with -D builds a region only inside that box (a test)
#   -N NO_DETAILED  "OUTPUT_NAME:COVERAGE[,COVERAGE...][:OVERVIEW_COVERAGE,...]", tiles with -c only: the map
#                OUT_DIR/OUTPUT_NAME.depth.obf of the tiles with the coverages of detailed maps cut out
#                (depth_osm_exclude.py: soundings inside dropped, contours cut at the edge); the overview section is
#                cut by OVERVIEW_COVERAGEs only, kept whole without them. The region Europe_contours writes the cut map
#                as Europe_contours (the one to use with the detailed maps), World_contours the same. Coverages are
#                cached in DATA_DIR/src/coverage
#   env FULL_COVERAGE=1  with -N also the map of the whole coverage, nothing cut out, as OUT_DIR/FULL_NAME.depth.obf
#                (Europe_full_coverage_contours, World_full_coverage_contours). It is not published, so the server
#                leaves it out: building it doubles the map sections of the two largest regions
#   -c MAP_CREATOR_DIR  unzipped OsmAndMapCreator: writes OUT_DIR/NAME.depth.obf (points need its --map-zooms)
#   -k           keep: do nothing when OUT_DIR/NAME.depth.obf already exists
#   env RENDERING_TYPES  rendering_types.xml for OsmAndMapCreator instead of its own (new tags before a nightly)
#   env MAX_SEGMENT  the longest contour segment in kilometres, default 50: a longer one is split with points on the
#                segment, so that the line keeps its shape but the renderer does not walk one segment over many
#                tiles (a long segment of the world contours made the map slow to draw)
#   env SIMPLIFY_TOPOLOGY=1  with SIMPLIFY > 0 simplify all contour lines of a tile together preserving topology,
#                so neighbouring depths do not cross; World_contours uses it with half a grid cell
#   env CUT_MIN_LENGTH_M  drop open contour pieces shorter than this many metres after cutting by a coverage;
#                World_contours uses 500 m, so a simplified contour leaves no tiny fragment at the coverage edge
#   env CUTLINE  GeoJSON polygon: only its inside is kept; the grid is cut at the first warp and the ENC cells at
#                their first parse, before any contour, point or area is made (the Gulf keeps only the Gulf side
#                of Florida, see gulf_cutline.geojson)
#   env LAND_MAX_HEIGHT  sea maps: positive raster heights above this many metres are clamped to it, default 5;
#                contours are not cut by the land polygons (CLIP_CONTOURS=1 is only an explicit experiment)
#
# Regions (-D DATA_DIR -n REGION), bounds of the published OBFs; options given on the command line win:
#   Netherlands_contours              Rijkswaterstaat 20 m 2024 over NCP 2019 over EMODnet DTM 2024, contours every 5 m
#                                     to 50 m and points, 0.0002 degree cells, 1 degree tiles; fill from the 20 m grid
#                                     in LAT (NLLAT2018)
#   Ireland_contours                  INFOMAR 10 m inshore over 25 m over EMODnet DTM 2024, LAT, as Netherlands_contours;
#                                     fill from the INFOMAR grids
#   France_contours                   SHOM coastal DTMs 5-20 m (11 zones), chart datum, only the 1 degree tiles touching
#                                     a zone; with france_filled.vrt EMODnet closes only holes enclosed by SHOM and the
#                                     coastal strip is interpolated; without it SHOM lies over EMODnet, fill SHOM;
#                                     all levels and fill bands share exact, unsmoothed geometry
#   Great_Britain_contours            UKHO ADMIRALTY surveys (BAG, averaged to 0.0002 degrees) over EMODnet DTM 2024,
#                                     LAT, as France_contours: only the 1 degree tiles touching a survey
#   Denmark_contours                  (not published, small gain) Danmarks Dybdemodel 50 m 2024 over EMODnet DTM 2024,
#                                     mean sea level, contours as
#                                     Netherlands_contours, 0.0005 degree cells (bilinear), 1 degree tiles, no fill
#   Europe_contours                   EMODnet DTM 2024, contours every 5 m to 50 m, 10 m to 200 m, 50 m to 1000 m,
#                                     then as the default, overview 0.02 degrees for zooms 5-8, 10 degree tiles;
#                                     depth areas from the same grid (FILL), pre-cut by the detailed maps
#                                     (AREA_EXCLUDE/AREA_CUT: the multipolygon relations cannot be cut after OSM);
#                                     Europe_* leave out the Kartverket coverage (Norway_contours) when it is downloaded;
#                                     written as Europe_contours without the coverage of Ireland, France, the Great
#                                     Britain surveys, the Netherlands and Norway (with FULL_COVERAGE=1 also
#                                     Europe_full_coverage_contours, all of EMODnet)
#   Europe_points                     EMODnet DTM 2024, points, 10 degree tiles
#   Norway_contours                   Kartverket Sjøkart - Dybdedata (vector), see build_depth_charts.sh
#   New-zealand_contours              LINZ chart vector data, 5 scale bands merged by depth_bands_merge.py (the largest
#                                     scale wins), then as Norway_contours; main islands only (165..180 E), and the
#                                     source north of 33 S is cut: its data there is wrong
#   World_contours                    GEBCO_2026 (15"), contours every 10 m to 300 m, 50 m to 1000 m, then as the
#                                     default - 2 and 5 m mean nothing in a 450 m grid, overview 0.02 degrees for
#                                     zooms 5-8, 15 degree tiles; written as World_contours without EMODnet (Europe_*,
#                                     overview too), the detailed regions, New Zealand and the CUDEM of the Gulf (with
#                                     FULL_COVERAGE=1 also World_full_coverage_contours, with everything)
#   World_Northern_hemisphere_points  GEBCO_2026, points, 15 degree tiles
#   World_Southern_hemisphere_points  GEBCO_2026, points, 15 degree tiles
#   Gulf_of_Mexico_north-west_contours  the US coast of the Gulf (-98..-80.5, 24..31.5): NOAA CUDEM 1/3" near the
#                                     coast over GEBCO_2026, contours as Europe and
#                                     points, 50 m cells (GEBCO bilinear, rings under 40 cells dropped), overview as
#                                     Europe, 3 degree tiles; NOAA ENC inside its approach and harbour charts; only
#                                     the Gulf side of Florida (gulf_cutline.geojson), the Atlantic is cut at the source
#
# Contours: cut the region (EPSG:4326) -> upsample -> smoothed copy -> set land to 0 m by the mask -> gdal_contour ->
# drop short closed rings and simplify (depth_contours_filter.py) -> ogr2osm with translations/contours_depth.py.
# Land is set after smoothing so that it does not pull the sea shallower, and set to 0 m rather than nodata so the
# contours run along the coast instead of stopping short of it.
# Points: land becomes nodata -> depth_points_osm.py --shoalest: per tier cell the shoalest water cell, placed where
# it is.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
V4=$(cd "$HERE/.." && pwd)
source "$HERE/depth_cpu.sh"
NAME=""; BBOX="${BBOX:-}"; GRID=""; LAND=""; OUT=""; CELL=""; UPSAMPLE=1; JOBS=4; SMOOTH=""; SMOOTH_FROM=""; MAP_CREATOR=""
DATA=""; TILE=0; TILE_WITH="${TILE_WITH:-}"; KEEP=0; LEVELS=""; TIERS=""; RESAMPLING=""; MIN_RING_CELLS=""; SIMPLIFY=""; OVERVIEW=""
SIMPLIFY_TOPOLOGY="${SIMPLIFY_TOPOLOGY:-}"; CUT_MIN_LENGTH_M="${CUT_MIN_LENGTH_M:-}"
NO_DETAILED=""; FULL_NAME=""; EXCLUDE=""; EXCLUDE_LAYER=""; ENC=""; ENC_AREAS=""; FILL=""; CUTLINE="${CUTLINE:-}"
AREA_EXCLUDE="${AREA_EXCLUDE:-}"; AREA_CUT="${AREA_CUT:-0}"; AREA_SIMPLIFY="${AREA_SIMPLIFY:-}"; FILL_CLASS="${FILL_CLASS:-}"
FILL_BANDS="${FILL_BANDS:-}"; BAND_CELL="${BAND_CELL:-0.25}"; BAND_SNAP="${BAND_SNAP:-100}"; BAND_JOIN="${BAND_JOIN:-0}"
BAND_SPLIT="${BAND_SPLIT:-0}"
# drying polygons smaller than this many square degrees are dropped: a patch of one or two cells of
# the grid has no isobath around it and reads as a stray box on the beach
DRY_MIN_AREA="${DRY_MIN_AREA:-}"
SHORE_FILL="${SHORE_FILL:-}"; SHORE_LIMIT="${SHORE_LIMIT:-3000}"; SHORE_DATA="${SHORE_DATA:-2000}"
SHORE_OPEN_WIDTH="${SHORE_OPEN_WIDTH:-100}"; SHORE_OPEN_DISTANCE="${SHORE_OPEN_DISTANCE:-150}"; SHORE_EDGE="${SHORE_EDGE:-200}"
SHORE_TILE="${SHORE_TILE:-2048}"; SHORE_MARGIN="${SHORE_MARGIN:-512}"; SHORE_JOBS="${SHORE_JOBS:-1}"
LAND_EXTRA="${LAND_EXTRA:-}"
# cut the contour lines by the land polygons: the land is 0 m in the contour raster, so a line between the last
# water cell and the first land cell can fall inside the land polygon. The shore fill of Europe needs it (one
# cell is 115 m there) and does it on its own; a detailed map has to ask for it
CLIP_CONTOURS="${CLIP_CONTOURS:-}"
# a contour segment longer than this many kilometres is split with intermediate points: a long segment made the
# renderer walk one segment over many tiles, which was slow (OsmAnd-core); see ogr2osm.py --max-segment
MAX_SEGMENT="${MAX_SEGMENT:-50}"
ENC_TIERS="0.05:9 0.02:10-11 0.008:12 0.003:13-14 0.001:15-"
# steps FROM:TO:STEP... : comma-separated levels
steps() { local s a b c out=""; for s; do IFS=: read -r a b c <<< "$s"; out+=$(seq "$a" "$c" "$b" | paste -sd, -),; done
	echo "${out%,}"; }
DEEP_LEVELS=$(steps 1000:6000:200 6500:11000:500)
EUROPE_LEVELS="2,$(steps 5:50:5 60:200:10 250:950:50),$DEEP_LEVELS"
LAND_NODATA=-32767
while [ $# -gt 0 ]; do
	case "$1" in
		-n) NAME=$2; shift 2 ;;
		-b) BBOX=$2; shift 2 ;;
		-i) GRID=$2; shift 2 ;;
		-m) LAND=$2; shift 2 ;;
		-o) OUT=$2; shift 2 ;;
		-l) LEVELS=$2; shift 2 ;;
		-p) TIERS=$2; shift 2 ;;
		-r) CELL=$2; shift 2 ;;
		-u) UPSAMPLE=$2; shift 2 ;;
		-j) JOBS=$2; shift 2 ;;
		-s) SMOOTH=$2; shift 2 ;;
		-d) SMOOTH_FROM=$2; shift 2 ;;
		-a) RESAMPLING=$2; shift 2 ;;
		-g) MIN_RING_CELLS=$2; shift 2 ;;
		-S) SIMPLIFY=$2; shift 2 ;;
		-c) MAP_CREATOR=$2; shift 2 ;;
		-D) DATA=$2; shift 2 ;;
		-t) TILE=$2; shift 2 ;;
		-k) KEEP=1; shift ;;
		-w) OVERVIEW=$2; shift 2 ;;
		-x) EXCLUDE=$2; shift 2 ;;
		-X) EXCLUDE_LAYER=$2; shift 2 ;;
		-e) ENC=$2; shift 2 ;;
		-F) FILL=$2; shift 2 ;;
		-N) NO_DETAILED=$2; shift 2 ;;
		-h|--help) sed -n '2,100p' "$0"; exit 0 ;;
		*) echo "Unknown option $1" >&2; exit 1 ;;
	esac
done
JOBS=$(depth_cpu_clamp "$JOBS")
SHORE_JOBS=$(depth_cpu_clamp "$SHORE_JOBS")
depth_cpu_apply
# The map creator is called from temporary working folders. Resolve it once here, before any
# branch changes the directory; New-zealand_contours merges its sections inside the case below.
if [ -n "$MAP_CREATOR" ]; then MAP_CREATOR=$(cd "$MAP_CREATOR" && pwd); fi
if [ -n "$DATA" ]; then
	EMODNET="$DATA/src/emodnet/emodnet_2024.vrt"; GEBCO="$DATA/src/gebco/gebco_2026.vrt"
	GEBCO_TIERS="0.3:6-9 0.05:10-12 0.02:13-"; OVERVIEW_Z5_8="0.02:5-8"
	# the whole US coast of the Gulf; World_contours cuts the CUDEM of this box out of itself
	GULF_BBOX="-98 24 -80.5 31.5"
	KARTVERKET=$(ls -d "$DATA"/src/norway/*.gdb 2>/dev/null | head -1 || true)
	NL="$DATA/src/netherlands"
	# coverage NAME "OPTIONS" SOURCE... : DATA/src/coverage/NAME.gpkg of depth_coverage.py, rebuilt when the sources
	# change (content of a small file such as a VRT, size and time of a large one); COVERAGE is set to it. A missing
	# source fails the build
	coverage() {
		local name=$1 opts=$2 src sig; shift 2
		COVERAGE="$DATA/src/coverage/$name.gpkg"
		for src in "$@"; do
			[ -e "$src" ] || { echo "$NAME: no $src for the $name coverage" >&2; exit 1; }
		done
		sig=$(python3 - "$opts" "$@" <<-'PY'
		import hashlib, os, sys
		h = hashlib.md5(sys.argv[1].encode())
		for p in sys.argv[2:]:
		    st = os.stat(p)
		    # a VRT keeps its content when its tiles are rebuilt: the time must always take part
		    h.update(b'%d %d' % (st.st_size, st.st_mtime))
		    if os.path.isfile(p) and st.st_size < 1 << 20:
		        h.update(open(p, 'rb').read())
		print(h.hexdigest())
		PY
		)
		mkdir -p "$DATA/src/coverage"
		# Europe_contours and World_contours may run at the same time: one of them builds a coverage, the other waits
		# (a lock left by a killed build, whose process is gone, is taken over)
		until mkdir "$COVERAGE.lock" 2>/dev/null; do
			pid=$(cat "$COVERAGE.lock/pid" 2>/dev/null || true)
			if [ -n "$pid" ] && ! kill -0 "$pid" 2>/dev/null; then rm -rf "$COVERAGE.lock"; continue; fi
			sleep 5
		done
		echo $$ > "$COVERAGE.lock/pid"
		if [ "$(cat "$COVERAGE.sig" 2>/dev/null)" != "$sig" ] || [ ! -f "$COVERAGE" ]; then
			echo "== coverage $name"
			rm -f "$COVERAGE" "$COVERAGE.sig"
			# shellcheck disable=SC2086
			python3 "$HERE/depth_coverage.py" $opts "$@" "$COVERAGE.tmp.gpkg" 2>&1 | grep -v numpy
			[ "${PIPESTATUS[0]}" -eq 0 ] || { rm -rf "$COVERAGE.lock"; exit 1; }
			mv "$COVERAGE.tmp.gpkg" "$COVERAGE"; echo "$sig" > "$COVERAGE.sig"
		fi
		rm -rf "$COVERAGE.lock"
	}
	gulf_coverages() {
		# The Gulf box also holds the Atlantic east of Florida: the components whose centroid is
		# east of -81.5 are not the Gulf. The Gulf map cuts only those out and keeps every bay,
		# shallow bank and ENC cell of the Gulf; the world map leaves out the whole box minus the
		# Atlantic components, so the Atlantic is covered by the world and no water is doubled.
		coverage gulf_atlantic "--bbox $GULF_BBOX --cell 0.01 --below 0 --shrink 0 --east-of -81.5 --add-box -81.15 26.7 -80.55 27.25" \
			"$GEBCO" "$DATA/src/cudem/cudem.vrt"
		GULF_ATLANTIC="$COVERAGE"
		coverage gulf "--bbox $GULF_BBOX --cell 0.01 --below 0 --exclude $GULF_ATLANTIC" \
			"$GEBCO" "$DATA/src/cudem/cudem.vrt"
		GULF_COVERAGE="$COVERAGE"
		coverage gulf_cut "--bbox $GULF_BBOX --cell 0.01 --shrink 0 --complement" "$GULF_ATLANTIC"
		GULF_CUT="$COVERAGE"
	}
	detailed_europe() {
		local c="" ie="$DATA/src/ireland" fr="$DATA/src/france" uk="$DATA/src/uk" nl="$DATA/src/netherlands"
		# the coverage of a detailed map is the area of its own data, not the footprint of the source: the
		# source may reach further than the map publishes (the INFOMAR grids go far west of Ireland, where
		# the map has no data), and the gap is filled by the wider map (EMODnet, GEBCO). The region
		# contour closes the cells without data inside the detailed map: the Europe coastal fill puts
		# its 0-2 m band there, and the gaps of the coverage would let those cells through on top of
		# the detailed map (square cells of the drying bank, 16.12.2026).
		if [ -f "$ie/fill/ireland_emodnet_base.vrt" ] && [ -f "$ie/fill/ireland_filled.vrt" ]; then
			ie_src=("$ie/fill/ireland_emodnet_base.vrt" "$ie/fill/ireland_filled.vrt")
			[ -f "$ie/ireland_emodnet_region.gpkg" ] && ie_src+=("$ie/ireland_emodnet_region.gpkg")
			coverage ireland "--shrink 0" "${ie_src[@]}"
		else
			coverage ireland "--shrink 0" "$ie/ireland.vrt"
		fi
		c+=",$COVERAGE"
		if [ -f "$fr/fill/france_filled.vrt" ]; then
			coverage france "--shrink 0" "$fr/fill/france_filled.vrt"
		else
			coverage france "--shrink 0" "$fr/france.vrt"
		fi
		c+=",$COVERAGE"
		if [ -f "$uk/emodnet_base.vrt" ] && [ -f "$uk/uk_filled.vrt" ]; then
			# the cells of the filled grid stop short of the intertidal zone (EMODnet holds the
			# drying banks as land heights there), and the Europe shore fill then paints its coarse
			# 0-2 m band over the detailed map (the Solway, 11.12.2026). The region contour is the
			# area of the detailed data itself, gaps between the data and the shore included; that
			# is what it is written for (depth_emodnet_base.py --region).
			uk_src=("$uk/emodnet_base.vrt" "$uk/uk_filled.vrt")
			[ -f "$uk/uk_emodnet_region.gpkg" ] && uk_src+=("$uk/uk_emodnet_region.gpkg")
			coverage uk "--shrink 0" "${uk_src[@]}"
		else
			coverage uk "--shrink 0" "$uk/uk.vrt"
		fi
		c+=",$COVERAGE"
		if [ -f "$nl/fill/netherlands_emodnet_base.vrt" ] && [ -f "$nl/fill/netherlands_filled.vrt" ]; then
			nl_src=("$nl/fill/netherlands_emodnet_base.vrt" "$nl/fill/netherlands_filled.vrt")
			[ -f "$nl/netherlands_emodnet_region.gpkg" ] && nl_src+=("$nl/netherlands_emodnet_region.gpkg")
			coverage netherlands "--shrink 0" "${nl_src[@]}"
		else
			coverage netherlands "--shrink 0" "$NL/bathymetrie_ncp_juni_2019.tif" "$NL/bodemhoogte_20mtr_2024.tif"
		fi
		c+=",$COVERAGE"
		coverage norway "--shrink 0 --layer datakvalitet" "${KARTVERKET:-$DATA/src/norway/Dybdedata.gdb}"; c+=",$COVERAGE"
		DETAILED_EUROPE=${c#,}
	}
	# the areas that the world map leaves to the other maps: the EMODnet coverage of Europe_contours, the
	# detailed maps of Europe, the Pacific map of LINZ and the Gulf
	world_exclusions() {
		detailed_europe
		# Europe_contours is published only within its bbox (-31.3 25.4 36 71.2), so the world leaves
		# out exactly that part of EMODnet; the rest of its coverage (Cape Verde, the Atlantic west
		# of 31 W) has no other map and must stay in the world on GEBCO
		coverage emodnet_europe "--cell 0.02 --bbox -31.3 25.4 36.0 71.2 --below 0 --shrink 0" "$EMODNET"; emodnet_europe=$COVERAGE
		# the Pacific map of LINZ: its box crosses the antimeridian, so the coverage is built in a continuous
		# longitude space. The areas are the vector data itself, so the cell only sets the tolerance of the
		# simplification. The contours and the soundings are data too: they reach 0.005° into the coverage, so that
		# the world leaves them out as well (the deep contours of the Ross Sea have no depth area around them, and a
		# sounding outside of every area would be drawn twice). The coverage is the convex hull of every connected
		# component of that data, as the base of the detailed maps of Europe is cut (depth_emodnet_base.py): the
		# gaps inside the chart data are closed, and the islands do not drag the empty water between them.
		local nz_layers="--layer area_1 --layer area_2 --layer area_3 --layer area_4 --layer area_5"
		nz_layers+=" --layer contour_1 --layer contour_2 --layer contour_3 --layer contour_4 --layer contour_5"
		nz_layers+=" --layer sounding_1 --layer sounding_2 --layer sounding_3 --layer sounding_4 --layer sounding_5"
		coverage new-zealand "--cell 0.001 --shrink 0 --radius 0.005 --hull 0.02 --bbox 145 -78.5 -143.8 -33 --max-extent 20 $nz_layers" \
			"$DATA/src/nz/linz_hydro.gpkg"; nz=$COVERAGE
		# the Gulf map covers its whole box (GEBCO with the CUDEM on top), so the world leaves the box out
		gulf_coverages; gulf=$GULF_CUT
		WORLD_EXCLUDE="$emodnet_europe,$DETAILED_EUROPE,$nz,$gulf"
	}
	case "$NAME" in
		Norway_contours)
			exec "$HERE/build_depth_charts.sh" -D "$DATA" -n "$NAME" -j "$JOBS" ${MAP_CREATOR:+-c "$MAP_CREATOR"} \
				$([ $KEEP -eq 1 ] && echo -k) ;;
		New-zealand_contours)
			# LINZ chart vector data: the scale bands merged (the largest scale wins), then built as Norway.
			# The data covers the whole Pacific (New Zealand, the Chatham and the Kermadec islands, the Ross
			# Sea, Samoa, Tonga, Fiji, the Cook islands), so the box crosses the antimeridian and the merge
			# and the mask walk over both halves of it. North of 33 S is cut: the source data there is wrong.
			: "${OUT:=$DATA/build}"
			if [ ! -f "$DATA/src/nz/linz_hydro.gpkg" ]; then
				echo "$NAME: no src/nz/linz_hydro.gpkg (download_all.sh --only nz, needs LINZ_API_KEY)" >&2; exit 1
			fi
			if [ $KEEP -eq 1 ] && [ -f "$OUT/$NAME.depth.obf" ]; then echo "== $NAME.depth.obf exists, kept"; exit 0; fi
			mkdir -p "$OUT"
			: "${NZ_BBOX:=145 -78.5 -143.8 -33}"
			# the land mask without the lakes: the OSM land polygons cover them, so the soundings of a lake
			# would be dropped as if they were on land and its depth areas cut away
			NZ_LAND="$DATA/src/nz/land_without_lakes.gpkg"
			if [ ! -f "$NZ_LAND" ]; then
				python3 "$HERE/depth_water_mask.py" "$DATA/mask/land_polygons.gpkg" "$NZ_LAND" \
					--area "$DATA/src/nz/linz_hydro.gpkg" --layer area_1 --layer area_2 --layer area_3 \
					--layer area_4 --layer area_5 --bbox $NZ_BBOX 2>&1 | grep -v numpy
			fi
			# the merged bands are kept: they only depend on the chart source
			if [ ! -f "$OUT/$NAME.bands.gpkg" ] || [ "$DATA/src/nz/linz_hydro.gpkg" -nt "$OUT/$NAME.bands.gpkg" ]; then
				python3 "$HERE/depth_bands_merge.py" "$DATA/src/nz/linz_hydro.gpkg" "$OUT/$NAME.bands.gpkg" \
					--bbox ${BBOX:-$NZ_BBOX} 2>&1 | grep -v numpy
			fi
			# the chart data of the box and the rest of the hull of its coverage: the GEBCO fill of the map
			# covers only the gaps, so the hull has no empty water inside it
			nz_layers="--layer area_1 --layer area_2 --layer area_3 --layer area_4 --layer area_5"
			nz_layers+=" --layer contour_1 --layer contour_2 --layer contour_3 --layer contour_4 --layer contour_5"
			nz_layers+=" --layer sounding_1 --layer sounding_2 --layer sounding_3 --layer sounding_4 --layer sounding_5"
			coverage new-zealand-charts "--cell 0.001 --shrink 0 --radius 0.005 --max-extent 20 --bbox $NZ_BBOX $nz_layers" \
				"$DATA/src/nz/linz_hydro.gpkg"; nz_charts=$COVERAGE
			coverage new-zealand-outside "--complement --bbox $NZ_BBOX --cell 0.0001 --shrink 0" "$DATA/src/coverage/new-zealand.gpkg"
			NZ_FILL_EXCLUDE="$nz_charts,$COVERAGE"; export NZ_FILL_EXCLUDE
			# the chart map alone; the fill is a map section of its own and the two are merged below
			TMP="${DEPTH_TMP:-$DATA/tmp}/$NAME.tmp"; rm -rf "$TMP"; mkdir -p "$TMP/charts"
			"$HERE/build_depth_charts.sh" -n "$NAME" -i "$OUT/$NAME.bands.gpkg" -m "$NZ_LAND" \
				-o "$TMP/charts" -j "$JOBS" ${MAP_CREATOR:+-c "$MAP_CREATOR"}
			if [ -n "$MAP_CREATOR" ]; then
				# the water inside the hull that the charts do not cover: the world's GEBCO. The box crosses the
				# antimeridian, so the fill is two builds, and all the sections keep the name of the map.
				export SECTION_NAME="$NAME"
				bash "$HERE/$(basename "$0")" -D "$DATA" -n New-zealand_fill-east -b "145 -78.5 180 -33" \
					-o "$TMP/fill_east" -c "$MAP_CREATOR" -j "$JOBS" || exit 1
				bash "$HERE/$(basename "$0")" -D "$DATA" -n New-zealand_fill-west -b "-180 -78.5 -143.8 -33" \
					-o "$TMP/fill_west" -c "$MAP_CREATOR" -j "$JOBS" || exit 1
				# the chart map and the fill are map sections of one map
				mkdir -p "$TMP/merge"
				(cd "$TMP/merge" && JAVA_OPTS="${JAVA_OPTS:--Xmx16g}" bash "$MAP_CREATOR/utilities.sh" merge-index \
					"$OUT/$NAME.depth.obf" "$TMP/charts/$NAME.depth.obf" "$TMP/fill_east/New-zealand_fill-east.depth.obf" \
					"$TMP/fill_west/New-zealand_fill-west.depth.obf" \
					> merge.log 2>&1) || { tail -20 "$TMP/merge/merge.log" >&2; exit 1; }
			else
				mv "$TMP/charts/$NAME.depth.obf" "$OUT/$NAME.depth.obf"
			fi
			# the merged bands (about 0.3 GB) are only an intermediate
			rm -f "$OUT/$NAME.bands.gpkg"; rm -rf "$TMP"; exit 0 ;;
		New-zealand_fill-east|New-zealand_fill-west)
			# The water inside the hull of the New Zealand chart data that the charts do not cover: the world's
			# GEBCO fills it, so that the hull has no empty gaps (as EMODnet fills in the UK map). The world leaves
			# the whole hull out, so the fill must be inside the same map, and the charts keep their own areas.
			: "${BBOX:=145 -78.5 -143.8 -33}"; : "${GRID:=$GEBCO}"; : "${LEVELS:=$(steps 10:300:10 350:950:50),$DEEP_LEVELS}"
			: "${SMOOTH:=4}"; : "${MIN_RING_CELLS:=8}"; : "${TIERS:=$GEBCO_TIERS}"
			: "${EXCLUDE:=${NZ_FILL_EXCLUDE:-}}"
			[ "$TILE" != 0 ] || TILE=15 ;;
		Netherlands_contours)
			# The Rijkswaterstaat grids in chart datum with the coastal gap closed by the Laplace fill
			# (netherlands_filled.vrt); without it, use the raw grids and the NSGI datum shift.
			NL_FILL="$NL/fill/netherlands_filled.vrt"
			# the EMODnet base limited to the contour of the detailed data
			NL_BASE="$NL/fill/netherlands_emodnet_base.vrt"
			: "${BBOX:=1.7 51.1 7.3 55.7}"
			if [ -f "$NL_FILL" ]; then
				if [ -f "$NL_BASE" ]; then
					: "${GRID:=$NL_BASE,$NL_FILL}"; : "${FILL:=$NL_FILL}"
				else
					: "${GRID:=$EMODNET,$NL_FILL}"; : "${FILL:=$NL_FILL}"
				fi
				if [ -f "$NL/fill/netherlands_filled_interp.vrt" ]; then
					: "${INTERP:=$NL/fill/netherlands_filled_interp.vrt}"
				fi
			else
				: "${GRID:=$EMODNET,$NL/bathymetrie_ncp_juni_2019.tif,$NL/bodemhoogte_20mtr_2024.tif}"
				if [ -f "$NL/nl_nsgi_nllat2018.tif" ]; then
					: "${FILL:=$NL/bodemhoogte_20mtr_2024.tif,$NL/nl_nsgi_nlgeo2018.tif,$NL/nl_nsgi_nllat2018.tif}"
				fi
			fi
			# the UK map has the priority: the Dutch map gives way to its whole coverage, the Thames
			# estuary and the North Sea off East Anglia. The coverage is on the working grid and is not
			# expanded: the Dutch data then reaches the edge of the UK data and no seam is left between
			# the two maps.
			if [ -f "$DATA/src/uk/emodnet_base.vrt" ] && [ -f "$DATA/src/uk/uk_filled.vrt" ]; then
				coverage uk_netherlands "--bbox 1.7 51.1 2.05 55.7 --cell 0.0002 --shrink 0" \
					"$DATA/src/uk/emodnet_base.vrt" "$DATA/src/uk/uk_filled.vrt"
				: "${EXCLUDE:=$COVERAGE}"
			elif [ -f "$DATA/src/uk/emodnet_home.vrt" ] && [ -f "$DATA/src/uk/uk_filled.vrt" ]; then
				coverage uk_netherlands "--bbox 1.7 51.1 7.3 55.7 --cell 0.001 --shrink -1" \
					"$DATA/src/uk/emodnet_home.vrt" "$DATA/src/uk/uk_filled.vrt"
				: "${EXCLUDE:=$COVERAGE}"
			fi
			# Depth areas are the faces between the map's own 0/2/5/10 m lines and the water
			# outline, not the cells of the grid: the cells leave a stepped edge and an empty
			# strip along the shore, where the coastal fill writes exactly 0 m. BAND_DRY traces
			# the 0 m line of the drying banks from the raster, BAND_CELL and BAND_SPLIT
			# classify a face by the raster median, DRY_MIN_AREA drops drying patches below
			# the survey resolution (a stray green box on the beach).
			FILL_BANDS=1; BAND_CELL=0.1; BAND_SPLIT=1; BAND_DRY=1; BAND_HOLES=10; DRY_MIN_AREA=1e-7
			: "${RESAMPLING:=auto}"; : "${CELL:=0.0002}"; : "${LEVELS:=2,5,10,15,20,25,30,35,40,45,50,100,200}"
			: "${SMOOTH_FROM:=5}"
			: "${TIERS:=0.01:11-12 0.005:13 0.0025:14-}"; [ "$TILE" != 0 ] || TILE=1 ;;
		Ireland_contours)
			# INFOMAR grids are LAT already: the fill needs no datum shift. The coastal gap is closed by
			# the Laplace fill (ireland_filled.vrt); without it, use the raw INFOMAR over EMODnet.
			IE="$DATA/src/ireland/ireland.vrt"
			IE_FILL="$DATA/src/ireland/fill/ireland_filled.vrt"
			# the EMODnet base limited to the contour of the detailed data
			IE_BASE="$DATA/src/ireland/fill/ireland_emodnet_base.vrt"
			: "${BBOX:=-11.8 51.2 -5.3 55.6}"
			if [ -f "$IE_FILL" ]; then
				if [ -f "$IE_BASE" ]; then
					: "${GRID:=$IE_BASE,$IE_FILL}"
				else
					: "${GRID:=$EMODNET,$IE_FILL}"
				fi
				: "${FILL:=$IE_FILL}"; : "${TILE_WITH:=$IE}"
				if [ -f "$DATA/src/ireland/fill/ireland_filled_interp.vrt" ]; then
					: "${INTERP:=$DATA/src/ireland/fill/ireland_filled_interp.vrt}"
				fi
			else
				: "${GRID:=$EMODNET,$IE}"; : "${FILL:=$IE}"
			fi
			# The UK map has the priority: the Irish map gives way to its whole coverage, the EMODnet base
			# on the British side of the midline and the UKHO surveys that reach into the Irish side. The
			# coverage is on the working grid and is not expanded, so that the Irish data reaches the edge
			# of the UK data and no seam is left between the two maps.
			if [ -f "$DATA/src/uk/emodnet_base.vrt" ] && [ -f "$DATA/src/uk/uk_filled.vrt" ]; then
				coverage uk_ireland "--bbox -8.7 51.2 -5.3 55.6 --cell 0.0002 --shrink 0" \
					"$DATA/src/uk/emodnet_base.vrt" "$DATA/src/uk/uk_filled.vrt"
				: "${EXCLUDE:=$COVERAGE}"
			elif [ -f "$DATA/src/uk/emodnet_home.vrt" ] && [ -f "$DATA/src/uk/uk_filled.vrt" ]; then
				coverage uk_ireland "--bbox -11.8 51.2 -5.3 55.6 --cell 0.001 --shrink -1" \
					"$DATA/src/uk/emodnet_home.vrt" "$DATA/src/uk/uk_filled.vrt"
				: "${EXCLUDE:=$COVERAGE}"
			fi
			# Depth areas are the faces between the map's own 0/2/5/10 m lines and the water
			# outline, as in France and Great Britain: the cells leave a stepped edge and an
			# empty strip along the shore, where the coastal fill writes exactly 0 m.
			FILL_BANDS=1; BAND_CELL=0.1; BAND_SPLIT=1; BAND_DRY=1; BAND_HOLES=10; DRY_MIN_AREA=1e-7
			: "${RESAMPLING:=auto}"; : "${CELL:=0.0002}"; : "${LEVELS:=2,5,10,15,20,25,30,35,40,45,50,100,200}"; : "${SMOOTH_FROM:=5}"
			: "${TIERS:=0.01:11-12 0.005:13 0.0025:14-}"; [ "$TILE" != 0 ] || TILE=1 ;;
		France_contours)
			# SHOM coastal DTMs in chart datum (PBMA), scattered along the Channel and Atlantic coast: only the 1 degree
			# tiles touching one of them are built. The filled grid adds EMODnet only in holes enclosed by SHOM.
			FR="$DATA/src/france/france.vrt"
			FR_DEPTH="$FR"
			[ ! -f "$DATA/src/france/fill/france_filled.vrt" ] || FR_DEPTH="$DATA/src/france/fill/france_filled.vrt"
			: "${BBOX:=-5.5 43.3 2.6 51.2}"; : "${FILL:=$FR_DEPTH}"; : "${TILE_WITH:=$FR}"
			if [ "$FR_DEPTH" = "$FR" ]; then : "${GRID:=$EMODNET,$FR}"; else : "${GRID:=$FR_DEPTH}"; fi
			if [ -f "$DATA/src/france/fill/france_filled_interp.vrt" ]; then
				: "${INTERP:=$DATA/src/france/fill/france_filled_interp.vrt}"
			fi
			# the UK map holds the surveys of the Channel and of the Channel Islands: the French map leaves that
			# water to it, so that the same ground is not charted twice. The coverage is on the working grid
			# and is not expanded, so that the French data reaches the edge of the UK data.
			if [ -f "$DATA/src/uk/uk_filled.vrt" ]; then
				coverage uk_filled "--bbox -5.5 49.8 2.05 51.2 --cell 0.0002 --shrink 0" \
					"$DATA/src/uk/uk_filled.vrt"; : "${EXCLUDE:=$COVERAGE}"
			elif [ -f "$DATA/src/uk/uk.vrt" ]; then
				coverage uk "" "$DATA/src/uk/uk.vrt"; : "${EXCLUDE:=$COVERAGE}"
			fi
			: "${RESAMPLING:=auto}"; : "${CELL:=0.0002}"; : "${LEVELS:=2,5,10,15,20,25,30,35,40,45,50,100,200}"; : "${SMOOTH_FROM:=5}"
			# the bands are the faces between the map's own water outline and 2/5/10 m lines, not the
			# raster cells (their 0.0002 degree steps are visible at a high zoom). The cell must be
			# small: 0.25 (the default) lets a face of the shallow banks merge with the deep water at
			# the cell edge, the median goes past the class and the band is lost. BAND_DRY adds the
			# 0 m line of the drying banks to the bands (not to the map contours), BAND_SPLIT splits
			# a face that a contour cut leaves joined to the deep water. A drying patch of one or
			# two cells at the beach is below the survey resolution and reads as a stray green box
			# (DRY_MIN_AREA): 1e-7 square degrees is 35 x 35 m here
			FILL_BANDS=1; BAND_CELL=0.1; BAND_SPLIT=1; BAND_DRY=1; BAND_HOLES=10; DRY_MIN_AREA=1e-7
			: "${TIERS:=0.01:11-12 0.005:13 0.0025:14-}"; [ "$TILE" != 0 ] || TILE=1 ;;
		Great_Britain_contours)
			# UKHO surveys downloaded by hand (download_all.sh uk): only the 1 degree tiles touching one of them.
			# uk_filled.vrt is uk.vrt with the coastal gap interpolated up to the coastline (uk_coastal_fill.py);
			# fall back to uk.vrt when the fill has not been built yet.
			UK="$DATA/src/uk/uk_filled.vrt"
			[ -f "$UK" ] || UK="$DATA/src/uk/uk.vrt"
			if [ ! -f "$UK" ]; then
				echo "$NAME: no src/uk/uk.vrt or uk_filled.vrt (surveys into src/uk/incoming, download_all.sh --only uk, check_sources.sh)" >&2
				exit 1
			fi
			# tile selection stays on the surveys: uk_filled.vrt covers the whole bbox with NaN
			UK_TILES="$DATA/src/uk/uk.vrt"
			[ -f "$UK_TILES" ] || UK_TILES="$UK"
			# The general EMODnet base, like the coastal underlay, ends at the midpoint to neighbouring land;
			# detailed UKHO surveys are not clipped by that line. The base is also limited to the contour
			# of the detailed data (emodnet_base.vrt, depth_emodnet_base.py); emodnet_home.vrt is the older
			# base with the midpoint only.
			UK_BASE="$DATA/src/uk/emodnet_base.vrt"
			[ -f "$UK_BASE" ] || UK_BASE="$DATA/src/uk/emodnet_home.vrt"
			[ -f "$UK_BASE" ] || { echo "$NAME: no $UK_BASE (run download_all.sh --only uk with the midpoint mask)" >&2; exit 1; }
			: "${BBOX:=-8.7 49.8 2.0 60.9}"; : "${GRID:=$UK_BASE,$UK}"; : "${FILL:=$UK}"; : "${TILE_WITH:=$UK_TILES}"
			# the cells whose value is interpolated (the gaps closed inside a survey, the blended transitions
			# and the coastal fill): no depth point is placed on them
			: "${INTERP:=}"
			for m in "$DATA/src/uk/uk_interp.vrt" "$DATA/src/uk/uk_filled_interp.vrt"; do
				[ -f "$m" ] && INTERP="${INTERP:+$INTERP,}$m"
			done
			# Depth areas are the faces between the map's own 0/2/5/10 m lines and the water
			# outline, not the cells of the grid: a band edge and its isobath share every vertex
			# and the band reaches the OSM shore instead of stopping half a cell short of it.
			# The 0 m line of the drying banks is traced from the raster (BAND_DRY) and the class
			# of a face is checked against the raster median (BAND_CELL, BAND_SPLIT).
			FILL_BANDS=1; BAND_CELL=0.1; BAND_SPLIT=1; BAND_DRY=1; BAND_HOLES=10; DRY_MIN_AREA=1e-7
			: "${RESAMPLING:=auto}"; : "${CELL:=0.0002}"; : "${LEVELS:=2,5,10,15,20,25,30,35,40,45,50,100,200}"; : "${SMOOTH_FROM:=5}"
			: "${TIERS:=0.01:11-12 0.005:13 0.0025:14-}"; [ "$TILE" != 0 ] || TILE=1 ;;
		Denmark_contours)
			# not published: 50 m against EMODnet's 115 m is a small gain, and a separate region would overlap
			# Europe_contours. Mean sea level, not chart datum: no fill, a drying band would be wrong on the tidal west
			# coast
			DK="$DATA/src/denmark/denmark.vrt"
			: "${BBOX:=7.5 54.4 15.6 57.9}"; : "${GRID:=$EMODNET,$DK}"; : "${CELL:=0.0005}"; : "${RESAMPLING:=bilinear}"
			: "${LEVELS:=2,5,10,15,20,25,30,35,40,45,50,100,200}"; : "${SMOOTH_FROM:=5}"
			: "${TIERS:=0.02:10-11 0.01:12 0.005:13-}"; [ "$TILE" != 0 ] || TILE=1 ;;
		Europe_contours)
			: "${BBOX:=-31.3 25.4 36.0 71.2}"; : "${GRID:=$EMODNET}"; : "${LEVELS:=$EUROPE_LEVELS}"
			: "${OVERVIEW:=$OVERVIEW_Z5_8}"
			if [ -n "$KARTVERKET" ]; then : "${EXCLUDE:=$KARTVERKET}"; : "${EXCLUDE_LAYER:=datakvalitet}"; fi
			# the map with the detailed regions cut out is the one to use, so it keeps the region name; the whole
			# EMODnet is built beside it under _full_coverage_ only with FULL_COVERAGE=1
			if [ -z "$NO_DETAILED" ]; then detailed_europe; NO_DETAILED="Europe_contours:$DETAILED_EUROPE"; fi
			# depth areas from the same EMODnet grid. They are cut by the detailed maps before OSM,
			# because the multipolygon relations of the areas cannot be cut by depth_osm_exclude.py.
			# The bands are built from the map's own 2/5/10 m lines, not from raster cells, so a band
			# edge and its isobath share every vertex; the cell path is too coarse for this grid.
			: "${FILL:=$EMODNET}"
			: "${FILL_BANDS:=1}"
			: "${AREA_SIMPLIFY:=0}"
			# the raw EMODnet stops short of the shore in places: fill the gap up to the water
			# outline, as the detailed maps do, and cut the lines/bands by that outline.
			# 2x2 smoothing removes the 0.001 degree staircase of this grid at z15-16; the
			# detailed maps have 0.0002 degree cells and need no smoothing.
			# EMODnet holds land (positive) cells in the intertidal zone, so a bay can be a
			# gap 2-3 km wide between the last negative depth and the shore. The default
			# 3000/2000 left the Baie de Saint-Germain-sur-Ay (49.2057/-1.6146) without the
			# 0-2 m band; its negative data is 2.7 km from the point. The France coastal fill
			# uses 6000 m, the same order here.
			: "${SHORE_FILL:=1}"
			EUROPE_SHORE_LIMIT="${EUROPE_SHORE_LIMIT:-6000}"; EUROPE_SHORE_DATA="${EUROPE_SHORE_DATA:-4000}"
			SHORE_LIMIT=$EUROPE_SHORE_LIMIT; SHORE_DATA=$EUROPE_SHORE_DATA
			: "${SMOOTH:=2}"
			AREA_EXCLUDE="$DETAILED_EUROPE"; AREA_CUT=1
			: "${FULL_NAME:=Europe_full_coverage_contours}"
			[ "$TILE" != 0 ] || TILE=10 ;;
		Europe_points)
			# the same area as Europe_contours: the two are one map, split into the contours and the points.
			# The EMODnet coverage outside the box (Cape Verde, the Atlantic west of 31 W, the Arctic) has
			# no other map, so it stays in the world on GEBCO.
			: "${BBOX:=-31.3 25.4 36.0 71.2}"; : "${GRID:=$EMODNET}"; : "${LEVELS:=none}"
			: "${TIERS:=0.25:7-8 0.1:9 0.04:10 0.02:11-12 0.01:13-}"; [ "$TILE" != 0 ] || TILE=10
			if [ -n "$KARTVERKET" ]; then : "${EXCLUDE:=$KARTVERKET}"; : "${EXCLUDE_LAYER:=datakvalitet}"; fi
			# the points of the general map are the same map as the contours of the general map: the detailed
			# regions are cut out of it as well
			if [ -z "$NO_DETAILED" ]; then detailed_europe; NO_DETAILED="Europe_points:$DETAILED_EUROPE"; fi
			: "${FULL_NAME:=Europe_full_coverage_points}" ;;
		World_contours)
			: "${BBOX:=-180 -79 180 85}"; : "${GRID:=$GEBCO}"; : "${LEVELS:=$(steps 10:300:10 350:950:50),$DEEP_LEVELS}"
			# the lakes and the depressions below the sea level are not the sea: they are masked out as land
			: "${LAND_EXTRA:=$DATA/mask/inland_water.gpkg}"
			: "${OVERVIEW:=$OVERVIEW_Z5_8}"
			# one unsmoothed section of the 15" grid is 3.1 GB, over the 2 GB limit of a map index: keep the
			# published smoothing of the world map (4x4 cells, rings under 8 cells dropped).
			# The 15" grid puts a vertex on almost every cell crossing; without simplification the contours
			# are 1.9 GB. Simplify all depths together by half a cell (1/480 degree, about 230 m at the
			# equator, below the grid resolution) so adjacent contours cannot cross and the map fits in ~0.7 GB.
			: "${SMOOTH:=4}"; : "${MIN_RING_CELLS:=8}"
			: "${SIMPLIFY:=0.0020833333333333333}"; : "${SIMPLIFY_TOPOLOGY:=1}"; : "${CUT_MIN_LENGTH_M:=500}"
			if [ -z "$NO_DETAILED" ]; then
				world_exclusions
				NO_DETAILED="World_contours:$WORLD_EXCLUDE:$emodnet_europe"
			fi
			# four map sections, built two at a time and merged: every part stays well below the 2 GB limit,
			# and the memory of the build stays moderate (two JVMs of 6 GB instead of one of 16 GB)
			: "${CONTOUR_PARTS:=4}"; : "${SECTION_HEAP:=-Xmx6g}"
			: "${FULL_NAME:=World_full_coverage_contours}"
			[ "$TILE" != 0 ] || TILE=15 ;;
		World_Northern_hemisphere_points)
			: "${BBOX:=-180 0 180 85}"; : "${GRID:=$GEBCO}"; : "${LEVELS:=none}"; : "${TIERS:=$GEBCO_TIERS}"
			# the lakes and the depressions below the sea level are not the sea: they are masked out as land
			: "${LAND_EXTRA:=$DATA/mask/inland_water.gpkg}"
			# the points of the world are the same map as the contours of the world: the areas of the other
			# maps are cut out of it as well
			if [ -z "$NO_DETAILED" ]; then
				world_exclusions
				NO_DETAILED="World_Northern_hemisphere_points:$WORLD_EXCLUDE"
			fi
			: "${FULL_NAME:=World_Northern_hemisphere_full_coverage_points}"
			[ "$TILE" != 0 ] || TILE=15 ;;
		Gulf_of_Mexico_north-west_contours)
			: "${BBOX:=$GULF_BBOX}"; : "${GRID:=$GEBCO,$DATA/src/cudem/cudem.vrt}"; : "${CELL:=0.0005}"
			: "${LEVELS:=$EUROPE_LEVELS}"; : "${SMOOTH_FROM:=5}"; : "${RESAMPLING:=bilinear}"; : "${MIN_RING_CELLS:=40}"
			: "${TIERS:=0.05:9-10 0.02:11-12 0.01:13 0.005:14-}"; : "${OVERVIEW:=$OVERVIEW_Z5_8}"
			# The box also holds the Atlantic east of Florida. gulf_coverages separates the
			# disconnected Atlantic components, but the shallow Atlantic coast (Nassau Sound, the
			# St Johns River, the lagoons behind the barrier islands) is connected to the Gulf
			# around the peninsula and belongs to that component. The fixed cutline keeps only
			# the Gulf side of Florida: the grid is cut by it at the very first warp and the ENC
			# cells at the first parse, so no grid contour, point or chart object of the Atlantic
			# side is produced at all. The Atlantic component coverage stays as a second cut.
			gulf_coverages
			GULF_CLIP="$HERE/gulf_cutline.geojson"
			[ -f "$GULF_CLIP" ] || { echo "$NAME: no $GULF_CLIP" >&2; exit 1; }
			CUTLINE="$GULF_CLIP"
			EXCLUDE="$GULF_ATLANTIC"
			if [ -d "$DATA/src/noaa_enc/ENC_ROOT" ]; then : "${ENC:=$DATA/src/noaa_enc/ENC_ROOT}"; fi
			[ "$TILE" != 0 ] || TILE=3 ;;
		World_Southern_hemisphere_points)
			: "${BBOX:=-180 -79 180 0}"; : "${GRID:=$GEBCO}"; : "${LEVELS:=none}"; : "${TIERS:=$GEBCO_TIERS}"
			# the lakes and the depressions below the sea level are not the sea: they are masked out as land
			: "${LAND_EXTRA:=$DATA/mask/inland_water.gpkg}"
			# the points of the world are the same map as the contours of the world: the areas of the other
			# maps are cut out of it as well
			if [ -z "$NO_DETAILED" ]; then
				world_exclusions
				NO_DETAILED="World_Southern_hemisphere_points:$WORLD_EXCLUDE"
			fi
			: "${FULL_NAME:=World_Southern_hemisphere_full_coverage_points}"
			[ "$TILE" != 0 ] || TILE=15 ;;
		*) echo "Unknown region '$NAME', see --help" >&2; exit 1 ;;
	esac
	: "${LAND:=$DATA/mask/land_polygons.gpkg}"; : "${OUT:=$DATA/build}"
# the rasters with the interpolated cells of the region: no depth point is placed on them
: "${INTERP:=}"
fi
# a cutline keeps only the inside of a polygon (a GeoJSON of the map's own area): the grid is
# warped with it before any contour, point or area is made, so the outside is nodata everywhere
CUT=(); [ -z "$CUTLINE" ] || CUT=(-cutline "$CUTLINE")
: "${LEVELS:=2,5,10,20,30,50,100,200,500,$DEEP_LEVELS}"; : "${SMOOTH:=1}"; : "${SMOOTH_FROM:=20}"; : "${RESAMPLING:=average}"; : "${MIN_RING_CELLS:=0}"; : "${SIMPLIFY:=0}"
[ "$LEVELS" != none ] || LEVELS=""
for v in NAME BBOX GRID LAND OUT; do
	[ -n "${!v}" ] || { echo "Missing $v, see --help" >&2; exit 1; }
done
[ -n "$LEVELS$TIERS" ] || { echo "Nothing to build: no contour levels and no point tiers" >&2; exit 1; }
read -r W S E N <<< "$BBOX"
: "${FULL_NAME:=$NAME}"  # the OBF of the whole region; with -N the cut one gets $NAME and this gets another
# the maps this run writes: without -N the region itself; with -N the cut map, and the map of the whole coverage only
# when env FULL_COVERAGE is set (Europe_full_coverage_contours, World_full_coverage_contours)
FULL_COVERAGE="${FULL_COVERAGE:-}"
BUILT=()
if [ -z "$NO_DETAILED" ] || [ -n "$FULL_COVERAGE" ]; then BUILT+=("$FULL_NAME.depth.obf"); fi
if [ -n "$NO_DETAILED" ]; then BUILT+=("${NO_DETAILED%%:*}.depth.obf"); fi
if [ $KEEP -eq 1 ]; then
	missing=""
	for f in "${BUILT[@]}"; do [ -f "$OUT/$f" ] || missing=$f; done
	[ -n "$missing" ] || { echo "== ${BUILT[*]} exist, kept (no -k to rebuild)"; exit 0; }
fi
mkdir -p "$OUT"; OUT=$(cd "$OUT" && pwd)
TMP="${DEPTH_TMP:-$DATA/tmp}/$NAME.tmp"; rm -rf "$TMP"; mkdir -p "$TMP"
# a Python segfault inside GDAL prints the Python stack
export PYTHONFAULTHANDLER=1
export GDAL_NUM_THREADS=$JOBS GDAL_HTTP_MAX_RETRY=5 GDAL_HTTP_RETRY_DELAY=5 GDAL_DISABLE_READDIR_ON_OPEN=EMPTY_DIR
started=$(date +%s)
step() { echo "== $(( $(date +%s) - started ))s $*"; }

# obf OSM_GZ [ZOOMS] : OBF with the map section only, printed path; the file is written to the working directory,
# named after the input
obf() {
	local osm=$1 zooms=${2:-} dir
	dir=$(mktemp -d "$TMP/obf.XXXX")
	(cd "$dir" && JAVA_OPTS="${JAVA_OPTS:--Xmx8g}" bash "$MAP_CREATOR/utilities.sh" generate-map "$osm" \
		${zooms:+--map-zooms=$zooms} ${RENDERING_TYPES:+--rendering-types=$RENDERING_TYPES} > obf.log 2>&1) || { tail -20 "$dir/obf.log" >&2; return 1; }
	ls "$dir"/*.obf 2>/dev/null | head -1 | grep . || { tail -20 "$dir/obf.log" >&2; return 1; }
}

# single OUTPUT OSM_GZ... [--map-zooms=ZOOMS] : one map section of many osm files
single() {
	local output=$1; shift
	local dir; dir=$(mktemp -d "$TMP/single.XXXX")
	(cd "$dir" && JAVA_OPTS="${JAVA_OPTS:-${SECTION_HEAP:--Xmx16g}}" bash "$MAP_CREATOR/utilities.sh" generate-single-map "$output" \
		--name="${SECTION_NAME:-$NAME}" "$@" ${RENDERING_TYPES:+--rendering-types=$RENDERING_TYPES} > single.log 2>&1) || { tail -20 "$dir/single.log" >&2; return 1; }
	# an old OsmAndMapCreator prints its usage for an unknown command and exits with 0
	[ -f "$output" ] || { tail -20 "$dir/single.log" >&2; return 1; }
	rm -rf "$dir"
}

# merge OUTPUT OBF... : one OBF of all their map sections
merge() {
	local output=$1; shift
	if [ $# -eq 1 ]; then mv "$1" "$output"; return; fi
	rm -f "$output"
	# in a folder of its own: merge-index keeps its POI database in the working folder under a name taken from the
	# output, which parallel tiles of one region share
	local dir; dir=$(mktemp -d "$TMP/merge.XXXX")
	(cd "$dir" && JAVA_OPTS="${JAVA_OPTS:--Xmx16g}" bash "$MAP_CREATOR/utilities.sh" merge-index "$output" "$@" > merge.log 2>&1) \
		|| { tail -20 "$dir/merge.log" >&2; return 1; }
	rm -rf "$dir"
}

# a map section is built from at most MAX_FILES tiles: the index of OsmAndMapCreator fails above 2048 files
MAX_FILES="${MAX_FILES:-2000}"

# map_sections OUTPUT ZOOMS OSM_GZ... : one map section per MAX_FILES files, built in parallel.
# The files of a section are the tiles of one kind, so a section that has to be split is split by the tile order.
map_sections() {
	local output=$1 zooms=$2; shift 2
	local -a chunk=()
	local part=0 f
	for f in "$@"; do
		chunk+=("$f")
		if [ ${#chunk[@]} -ge "$MAX_FILES" ]; then
			single "${output%.obf}_$part.obf" $zooms "${chunk[@]}" & PIDS+=($!)
			OBFS+=("${output%.obf}_$part.obf")
			part=$((part + 1)); chunk=()
		fi
	done
	if [ ${#chunk[@]} -gt 0 ]; then
		single "${output%.obf}_$part.obf" $zooms "${chunk[@]}" & PIDS+=($!)
		OBFS+=("${output%.obf}_$part.obf")
	fi
}

# ENC: charted contours and soundings where approach and harbour cells exist; the grid is left out there (-x)
ENC_OSM=()
if [ -n "$ENC" ]; then
	step "ENC cells of $ENC"
	# with -c the ENC .osm.gz are only map sections: kept in TMP, removed with it
	ENC_OUT="$OUT"; [ -z "$MAP_CREATOR" ] || ENC_OUT="$TMP"
	ENC_CLIP=(); [ -z "${GULF_CLIP:-}" ] || ENC_CLIP=(--clip "$GULF_CLIP")
	python3 "$HERE/depth_enc_osm.py" "$ENC" --bbox "$W" "$S" "$E" "$N" --bands "${ENC_BANDS:-4,5,6}" --contours "$ENC_OUT/${NAME}_enc.osm.gz" \
		--minor "$ENC_OUT/${NAME}_enc_minor.osm.gz" --areas "$TMP/enc_areas.gpkg" --soundings "$TMP/enc_soundings.gpkg" --coverage "$TMP/enc_coverage.gpkg" \
		"${ENC_CLIP[@]}" 2>&1 | grep -v numpy
	if [ -n "${GULF_ATLANTIC:-}" ]; then
		EXCLUDE="$TMP/enc_coverage.gpkg,$GULF_ATLANTIC"
	else
		EXCLUDE="$TMP/enc_coverage.gpkg"
	fi
	EXCLUDE_LAYER=coverage
	ENC_OSM+=("$ENC_OUT/${NAME}_enc.osm.gz:" "$ENC_OUT/${NAME}_enc_minor.osm.gz:15-")
	python3 "$HERE/depth_areas_osm.py" "$TMP/enc_areas.gpkg" "$ENC_OUT/${NAME}_enc_areas.osm.gz" --layer areas \
		--field mindepth --field-max maxdepth --soundings "$TMP/enc_soundings.gpkg" --land "$LAND" \
		--bbox "$W" "$S" "$E" "$N" --max-segment "$MAX_SEGMENT" 2>&1 | grep -v numpy
	# multipolygons: generate-map, not generate-single-map
	ENC_AREAS="$ENC_OUT/${NAME}_enc_areas.osm.gz"
	spacings=""; for tier in $ENC_TIERS; do spacings+="${tier%%:*} "; done
	python3 "$HERE/depth_soundings_osm.py" "$TMP/enc_soundings.gpkg" "$ENC_OUT/${NAME}_enc_points" --layer soundings \
		--field depth --tiers "$spacings" --land "$LAND" --land-cell 0.0001 --bbox "$W" "$S" "$E" "$N" --first-id 900000000 2>&1 | grep -v numpy
	i=0
	for tier in $ENC_TIERS; do i=$((i + 1)); ENC_OSM+=("$ENC_OUT/${NAME}_enc_points$i.osm.gz:${tier#*:}"); done
fi

if [ -z "$CELL" ]; then
	CELL=$(gdalinfo -json "${GRID%%,*}" | python3 -c 'import json,sys; print(abs(json.load(sys.stdin)["geoTransform"][1]))')
	# a projected grid (metres) gets the cell of the same size in degrees
	if python3 -c "import sys; sys.exit(0 if float('$CELL') > 1 else 1)"; then
		CELL=$(python3 -c "print(float('$CELL') / 111320)")
	fi
fi
FINE=$(python3 -c "print(float('$CELL') / float('$UPSAMPLE'))")
CONTOUR_SIMPLIFY=${SIMPLIFY:-$(python3 -c "print(float('$FINE') / 2)")}
AREA_SIMPLIFY=${AREA_SIMPLIFY:-${SIMPLIFY:-$(python3 -c "print(float('$CELL') / 2)")}}
SIMPLIFY_TOPOLOGY_OPT=()
[ "${SIMPLIFY_TOPOLOGY:-}" = 1 ] && SIMPLIFY_TOPOLOGY_OPT=(--simplify-topology)

TILES=$(python3 -c "
import math
w, s, e, n, t = $W, $S, $E, $N, float('$TILE')
if t <= 0 or (e - w <= t and n - s <= t):
    raise SystemExit
# TILE_WITH: only the tiles touching one of the files of this raster (a VRT of scattered zones)
zones = None
if '$TILE_WITH':
    from osgeo import gdal
    gdal.UseExceptions()
    zones = []
    for f in gdal.Open('$TILE_WITH').GetFileList()[1:]:
        ds = gdal.Open(f); g = ds.GetGeoTransform()
        zones.append((g[0], g[3] + g[5] * ds.RasterYSize, g[0] + g[1] * ds.RasterXSize, g[3]))
for i in range(math.ceil((e - w) / t)):
    for j in range(math.ceil((n - s) / t)):
        x0, y0 = w + i * t, s + j * t
        x1, y1 = min(x0 + t, e), min(y0 + t, n)
        if zones is not None and not any(a < x1 and c > x0 and b < y1 and d > y0 for a, b, c, d in zones):
            continue
        print('%s_%02d_%02d %g %g %g %g' % ('$NAME', i, j, x0, y0, x1, y1))
")
if [ -n "$TILES" ]; then
	step "$NAME: $(echo "$TILES" | wc -l | tr -d ' ') tiles of $TILE degrees, $JOBS at a time"
	TILE_OUT="$TMP/tiles"; mkdir -p "$TILE_OUT"
	export SELF="$0" GRID LAND LEVELS TIERS CELL UPSAMPLE SMOOTH SMOOTH_FROM RESAMPLING MIN_RING_CELLS SIMPLIFY SIMPLIFY_TOPOLOGY CUT_MIN_LENGTH_M OVERVIEW EXCLUDE CUTLINE \
		EXCLUDE_LAYER FILL MAP_CREATOR TILE_OUT INTERP LAND_EXTRA AREA_EXCLUDE AREA_CUT AREA_SIMPLIFY FILL_CLASS \
		FILL_BANDS BAND_CELL BAND_SNAP BAND_JOIN BAND_SPLIT BAND_DRY BAND_HOLES DRY_MIN_AREA AREA_DRY SHORE_FILL SHORE_LIMIT SHORE_DATA \
		SHORE_OPEN_WIDTH SHORE_OPEN_DISTANCE SHORE_EDGE SHORE_TILE SHORE_MARGIN SHORE_JOBS CLIP_CONTOURS
	echo "$TILES" | xargs -P "$JOBS" -L 1 bash -c '
		name=$1; shift
		args=(-n "$name" -b "$*" -i "$GRID" -m "$LAND" -o "$TILE_OUT" -l "${LEVELS:-none}" -p "$TIERS" -r "$CELL" \
			-u "$UPSAMPLE" -s "$SMOOTH" -d "$SMOOTH_FROM" -a "$RESAMPLING" -g "$MIN_RING_CELLS" -S "$SIMPLIFY" -w "$OVERVIEW" \
			-x "$EXCLUDE" -X "$EXCLUDE_LAYER" -F "$FILL" -j 1)
		JAVA_OPTS="${JAVA_OPTS:--Xmx2g}" bash "$SELF" "${args[@]}" > "$TILE_OUT/$name.log" 2>&1 \
			|| { echo "FAILED tile $name:"; tail -20 "$TILE_OUT/$name.log"; exit 255; }
		echo "tile $name: $(tail -1 "$TILE_OUT/$name.log")"' _
	if [ -n "$MAP_CREATOR" ]; then
		# sections DIR OUTPUT : the map sections of the tiles in DIR, built in parallel (each in its own JVM), merged
		sections() {
			local dir=$1 output=$2 pre; pre="$TMP/$(basename "$1")_"
			local f col g cols i j split; local -a files pids
			OBFS=(); PIDS=()
			contours=("$dir"/*_[0-9][0-9]_[0-9][0-9].osm.gz)
			if [ -f "${contours[0]}" ]; then
				step "contours obf of ${#contours[@]} tiles"
				if [ "${CONTOUR_PARTS:-1}" -gt 1 ]; then
					# Split the tiles by their column: every part is a contiguous set of columns, so no part
					# approaches the 2 GB limit and the parts meet exactly at tile edges. Parts are built two at
					# a time, one Java each, to keep the load and the memory of the build moderate.
					cols=0
					for f in "${contours[@]}"; do
						col=$(basename "$f" | sed -E 's/.*_([0-9]{2})_[0-9]{2}\.osm\.gz/\1/')
						[ "$((10#$col))" -gt "$cols" ] && cols=$((10#$col))
					done
					split="$TMP/split"; rm -rf "$split"; mkdir -p "$split"
					for f in "${contours[@]}"; do
						col=$(basename "$f" | sed -E 's/.*_([0-9]{2})_[0-9]{2}\.osm\.gz/\1/')
						g=$(( (10#$col) * CONTOUR_PARTS / (cols + 1) ))
						[ "$g" -ge "$CONTOUR_PARTS" ] && g=$((CONTOUR_PARTS - 1))
						mkdir -p "$split/$g"; ln -sf "$f" "$split/$g/"
					done
					for ((i = 0; i < CONTOUR_PARTS; i += 2)); do
						pids=()
						for ((j = i; j < i + 2 && j < CONTOUR_PARTS; j++)); do
							files=("$split/$j"/*.osm.gz)
							[ -f "${files[0]}" ] || continue
							step "contours obf of ${#files[@]} tiles, part $((j + 1)) of $CONTOUR_PARTS"
							single "${pre}contours$j.obf" "${files[@]}" & pids+=($!); OBFS+=("${pre}contours$j.obf")
						done
						for pid in "${pids[@]}"; do wait "$pid" || exit 1; done
					done
				else
					map_sections "${pre}contours.obf" "" "${contours[@]}"
				fi
			fi
			overview=("$dir"/*_overview.osm.gz)
			if [ -n "$OVERVIEW" ] && [ -f "${overview[0]}" ]; then
				step "overview obf of ${#overview[@]} tiles"
				map_sections "${pre}overview.obf" "--map-zooms=${OVERVIEW#*:}" "${overview[@]}"
			fi
			i=0
			for tier in $TIERS; do
				i=$((i + 1)); points=("$dir"/*_points$i.osm.gz)
				[ -f "${points[0]}" ] || continue
				step "points $i obf of ${#points[@]} tiles"
				map_sections "${pre}points$i.obf" "--map-zooms=${tier#*:}" "${points[@]}"
			done
			if [ -n "$ENC_AREAS" ]; then
				obf "$ENC_AREAS" > "${pre}enc_areas.section" & PIDS+=($!)
			fi
			areas=("$dir"/*_areas.osm.gz)
			if [ -n "${AREAS_OBF:-}" ] && [ -f "$AREAS_OBF" ]; then
				# a ready areas section, e.g. built with an explicit 15-22 level: the default section of a
				# multi-tile build is generalized at z14 and the 0/2/5 bands vanish at z20
				step "depth areas obf: $(basename "$AREAS_OBF")"
				OBFS+=("$AREAS_OBF")
			elif [ -f "${areas[0]}" ]; then
				step "depth areas obf of ${#areas[@]} tiles"
				# A 15-22 level keeps the full detail at z15+; with the default single level the writer
				# generalizes the bands at z14 and the 0/2/5 bands vanish at z20 while -1 survives. The
				# 13-14 level is the coarse fill for the overview zooms.
				map_sections "${pre}areas.obf" "--map-zooms=13-14;15-22" "${areas[@]}"
			fi
			for e in ${ENC_OSM[@]+"${ENC_OSM[@]}"}; do
				o="${pre}$(basename "${e%%:*}" .osm.gz).obf"; z=${e#*:}
				single "$o" ${z:+--map-zooms="$z"} "${e%%:*}" & PIDS+=($!); OBFS+=("$o")
			done
			[ ${#OBFS[@]} -gt 0 ] || { echo "no tile has depth data" >&2; exit 1; }
			for pid in "${PIDS[@]}"; do wait "$pid" || exit 1; done
			if [ -n "$ENC_AREAS" ]; then OBFS+=("$(cat "${pre}enc_areas.section")"); fi
			step "merge ${#OBFS[@]} map sections into $(basename "$output")"
			merge "$output" "${OBFS[@]}"
		}
		if [ -z "$NO_DETAILED" ] || [ -n "$FULL_COVERAGE" ]; then
			sections "$TILE_OUT" "$OUT/$FULL_NAME.depth.obf"
		fi
		if [ -n "$NO_DETAILED" ]; then
			IFS=: read -r nd_name nd_cover nd_overview <<< "$NO_DETAILED"
			step "$nd_name: the tiles without the detailed coverage"
			nd_dir="$TMP/no_detailed"; mkdir -p "$nd_dir"
			cut_tile() {
				local tile=$1 cover=$nd_cover args=() c
				case $tile in
					*_overview.osm.gz) cover=$nd_overview ;;
					*_areas.osm.gz) [ "${AREA_CUT:-0}" = 1 ] && { cp "$tile" "$nd_dir/"; return; } ;;
				esac
				if [ -z "$cover" ]; then cp "$tile" "$nd_dir/"; return; fi
				IFS=, read -ra covers <<< "$cover"
				for c in "${covers[@]}"; do args+=(--exclude "$c"); done
				case $tile in
					*_overview.osm.gz) ;;
					*) [ -z "${CUT_MIN_LENGTH_M:-}" ] || args+=(--min-length-m "$CUT_MIN_LENGTH_M") ;;
				esac
				python3 "$HERE/depth_osm_exclude.py" "$tile" "$nd_dir/$(basename "$tile")" "${args[@]}" 2>&1 | grep -v numpy
				status=${PIPESTATUS[0]}
				[ "$status" -eq 0 ] || return "$status"
			}
			export -f cut_tile; export HERE nd_dir nd_cover nd_overview
			ls "$TILE_OUT"/*.osm.gz | xargs -P "$JOBS" -n 1 bash -c 'cut_tile "$0" || exit 255' \
				|| { echo "FAILED cutting the detailed coverage" >&2; exit 1; }
			sections "$nd_dir" "$OUT/$nd_name.depth.obf"
		fi
	else
		rm -rf "$OUT/$NAME.tiles"; mkdir -p "$OUT/$NAME.tiles"
		mv "$TILE_OUT"/*.osm.gz "$OUT/$NAME.tiles/" 2>/dev/null || true
	fi
	rm -rf "$TMP"
	step "done: $(cd "$OUT" && du -sh ${BUILT[@]+"${BUILT[@]}"} 2>/dev/null | awk '{printf "%s (%s) ", $2, $1}')"
	exit 0
fi

# the grid is cut with a margin of 8 smoothing cells around the box: the smoothing and the contours near an edge then
# see the same cells in both tiles that share it, and the contours are cut to the box (depth_contours_filter.py --bbox)
# so that their ends meet. The margin is a whole number of smoothing cells, so the smoothed cells line up across tiles
read -r GW GS GE GN <<< "$(python3 -c "
m = float('$CELL') * float('$SMOOTH') * 8
print(*(round(v, 10) for v in ($W - m, $S - m, $E + m, $N + m)))")"

# fill: its grid brought to chart datum; that grid replaces the original in GRID, so contours and fill share a datum
if [ -n "$FILL" ]; then
	IFS=, read -r fill_grid fill_plus fill_minus <<< "$FILL"
	warp() { gdalwarp -q -overwrite -t_srs EPSG:4326 -te "$GW" "$GS" "$GE" "$GN" -tr "$CELL" "$CELL" -r "$2" -ot Float32 \
		-dstnodata nan "${CUT[@]}" "$1" "$3"; }
	# a grid in chart datum is used as it is
	if [ -n "$fill_plus" ]; then
		step "fill grid to chart datum"
		warp "$fill_grid" average "$TMP/fill.tif"
		warp "$fill_plus" bilinear "$TMP/fill_plus.tif"; warp "$fill_minus" bilinear "$TMP/fill_minus.tif"
		# sum of the bands with NaN where any is missing: a VRT pixel function, no numpy needed
		srcs="<SimpleSource><SourceFilename relativeToVRT=\"1\">fill.tif</SourceFilename><SourceBand>1</SourceBand></SimpleSource>"
		srcs+="<SimpleSource><SourceFilename relativeToVRT=\"1\">fill_plus.tif</SourceFilename><SourceBand>1</SourceBand></SimpleSource>"
		srcs+="<ComplexSource><SourceFilename relativeToVRT=\"1\">fill_minus.tif</SourceFilename><SourceBand>1</SourceBand><ScaleRatio>-1</ScaleRatio></ComplexSource>"
		size=$(gdalinfo -json "$TMP/fill.tif" | python3 -c 'import json,sys; print(*json.load(sys.stdin)["size"])')
		gt=$(gdalinfo -json "$TMP/fill.tif" | python3 -c 'import json,sys; print(",".join(map(repr, json.load(sys.stdin)["geoTransform"])))')
		cat > "$TMP/fill_sum.vrt" <<-VRT
		<VRTDataset rasterXSize="${size% *}" rasterYSize="${size#* }"><SRS>EPSG:4326</SRS><GeoTransform>$gt</GeoTransform>
		<VRTRasterBand dataType="Float32" band="1" subClass="VRTDerivedRasterBand"><NoDataValue>nan</NoDataValue>
		<PixelFunctionType>sum</PixelFunctionType><PixelFunctionArguments propagateNoData="true"/>$srcs
		</VRTRasterBand></VRTDataset>
		VRT
		gdal_translate -q -co COMPRESS=DEFLATE -co TILED=YES "$TMP/fill_sum.vrt" "$TMP/fill_datum.tif"
		rm -f "$TMP/fill.tif" "$TMP/fill_plus.tif" "$TMP/fill_minus.tif" "$TMP/fill_sum.vrt"
		grids=""; IFS=, read -ra parts <<< "$GRID"
		for g in "${parts[@]}"; do [ "$g" = "$fill_grid" ] && g="$TMP/fill_datum.tif"; grids+="${grids:+,}$g"; done
		GRID=$grids
	fi
fi

step "cut $NAME ($W $S $E $N), cell $CELL deg, upsampled x$UPSAMPLE"
if [ "$RESAMPLING" = auto ]; then
	cuts=(); IFS=, read -ra grids <<< "$GRID"
	for g in "${grids[@]}"; do
		cell=$(gdalinfo -json "$g" | python3 -c 'import json,sys; c = abs(json.load(sys.stdin)["geoTransform"][1]); print(c / 111320 if c > 1 else c)')
		r=$(python3 -c "print('bilinear' if float('$cell') > 1.5 * float('$CELL') else 'average')")
		gdalwarp -q -overwrite -t_srs EPSG:4326 -te "$GW" "$GS" "$GE" "$GN" -tr "$CELL" "$CELL" -r "$r" -ot Float32 \
			-dstnodata nan "${CUT[@]}" -multi -wo NUM_THREADS="$JOBS" "$g" "$TMP/cut${#cuts[@]}.tif"
		cuts+=("$TMP/cut${#cuts[@]}.tif")
	done
	gdalwarp -q -overwrite -srcnodata nan -dstnodata nan -co COMPRESS=DEFLATE -co TILED=YES "${cuts[@]}" "$TMP/grid.tif"
	rm -f "${cuts[@]}"
else
	gdalwarp -q -overwrite -t_srs EPSG:4326 -te "$GW" "$GS" "$GE" "$GN" -tr "$CELL" "$CELL" -r "$RESAMPLING" -ot Float32 \
		-dstnodata nan "${CUT[@]}" -multi -wo NUM_THREADS="$JOBS" -co COMPRESS=DEFLATE -co TILED=YES ${GRID//,/ } "$TMP/grid.tif"
fi
step "land mask"
ogr2ogr -q -f GPKG -spat "$GW" "$GS" "$GE" "$GN" -clipsrc "$GW" "$GS" "$GE" "$GN" -nlt MULTIPOLYGON "$TMP/land.gpkg" "$LAND"
LAND_LAYER=$(ogrinfo -q "$TMP/land.gpkg" | awk -F'[: ]+' 'NR==1{print $2}')
# the extra land: the inland water (the lakes and the depressions below the sea level) is land for the map
LAND_LAYER_ARGS="-l $LAND_LAYER"
if [ -n "$LAND_EXTRA" ]; then
	IFS=, read -ra land_extra <<< "$LAND_EXTRA"
	for f in "${land_extra[@]}"; do
		[ -f "$f" ] || { echo "no $f, the inland water is not masked out"; continue; }
		extra_layer=$(ogrinfo -ro -q "$f" | awk -F'[: ]+' 'NR==1{print $2}')
		ogr2ogr -q -f GPKG -update -nln "$extra_layer" -spat "$GW" "$GS" "$GE" "$GN" \
			-clipsrc "$GW" "$GS" "$GE" "$GN" -nlt MULTIPOLYGON "$TMP/land.gpkg" "$f"
		LAND_LAYER_ARGS="$LAND_LAYER_ARGS -l $extra_layer"
	done
fi
# coastal fill: the raw grid stops short of the shore in places (a strip of NoData with a stepped
# edge), and the contours/bands break on that edge. The detailed maps fill the corridor between the
# data and the shore. The shore is rasterised once for the whole tile: the full water outline is a
# single 2.9 million vertex multipolygon, and rasterising it per fill tile took 7 minutes.
SHORE_FILL_VRT=""
if [ "${SHORE_FILL:-0}" != 0 ]; then
	step "land mask for the shore fill"
	rm -f "$TMP/fill_land.tif"
	gdal_rasterize -q -burn 1 -at $LAND_LAYER_ARGS -te "$GW" "$GS" "$GE" "$GN" -tr "$CELL" "$CELL" \
		-ot Byte -init 0 "$TMP/land.gpkg" "$TMP/fill_land.tif"
	step "the gap between the grid data and the shore"
	mkdir -p "$TMP/fill/europe"
	python3 "$HERE/shore_fill.py" "$TMP/grid.tif" - "$TMP/fill/europe" --land-raster "$TMP/fill_land.tif" \
		--name europe_filled --limit "$SHORE_LIMIT" --data-limit "$SHORE_DATA" \
		--open-width "$SHORE_OPEN_WIDTH" --open-distance "$SHORE_OPEN_DISTANCE" --edge "$SHORE_EDGE" \
		--tile "$SHORE_TILE" --margin "$SHORE_MARGIN" --all-touched -j "$SHORE_JOBS" 2>&1 | tail -2
	[ -f "$TMP/fill/europe/europe_filled.vrt" ] && SHORE_FILL_VRT="$TMP/fill/europe/europe_filled.vrt"
fi
# exclude RASTER : nodata where the EXCLUDE polygons are
exclude() {
	[ -n "$EXCLUDE" ] || return 0
	local f layer; local -a files
	IFS=, read -ra files <<< "$EXCLUDE"
	for f in "${files[@]}"; do
		layer="$EXCLUDE_LAYER"
		[ -n "$layer" ] || layer=$(ogrinfo -ro -q "$f" | awk -F'[: ]+' 'NR==1{print $2}')
		gdal_rasterize -q -burn nan -l "$layer" "$f" "$1"
	done
}
OBFS=()

if [ -n "$LEVELS" ]; then
	if [ -n "$SHORE_FILL_VRT" ] && [ -f "$SHORE_FILL_VRT" ]; then
		step "the contour raster from the shore-filled grid"
		gdalwarp -q -overwrite -te "$GW" "$GS" "$GE" "$GN" -tr "$FINE" "$FINE" -r near -ot Float32 -dstnodata nan \
			-co COMPRESS=DEFLATE -co TILED=YES "$SHORE_FILL_VRT" "$TMP/contour_grid.tif"
	else
		cp "$TMP/grid.tif" "$TMP/contour_grid.tif"
		if [ "$UPSAMPLE" != 1 ]; then
			gdalwarp -q -overwrite -tr "$FINE" "$FINE" -r cubicspline -multi -wo NUM_THREADS="$JOBS" \
				-co COMPRESS=DEFLATE -co TILED=YES "$TMP/grid.tif" "$TMP/contour_grid.tif"
		fi
	fi
	# Sea maps: positive heights are land, not depth. The contours may enter the low shore,
	# but land above 5 m is not part of the sea map: clamp it to 5 m. The drying banks above
	# the chart datum stay (turning them to NoData removed the Mont-Saint-Michel tidal flat).
	# Lake builders are separate and keep their heights.
	step "cut land heights above ${LAND_MAX_HEIGHT:-5} m"
	gdal_calc.py --hideNoData -A "$TMP/contour_grid.tif" \
		--calc="numpy.where(numpy.isfinite(A) & (A > ${LAND_MAX_HEIGHT:-5}), ${LAND_MAX_HEIGHT:-5}, A)" \
		--outfile="$TMP/contour_grid_cut.tif" --NoDataValue=nan --type=Float32 \
		--co=COMPRESS=DEFLATE --co=TILED=YES --quiet \
		|| { echo "gdal_calc failed on $TMP/contour_grid.tif" >&2; exit 1; }
	mv "$TMP/contour_grid_cut.tif" "$TMP/contour_grid.tif"
	exclude "$TMP/contour_grid.tif"
	if [ "$SMOOTH" != 1 ]; then
		step "common smoothed grid for every level: average over $SMOOTH cells"
		COARSE=$(python3 -c "print(float('$FINE') * float('$SMOOTH'))")
		# -tap: smoothing cells on multiples of COARSE everywhere, the same in neighbouring tiles
		gdalwarp -q -overwrite -tap -tr "$COARSE" "$COARSE" -r average -multi -wo NUM_THREADS="$JOBS" \
			"$TMP/contour_grid.tif" "$TMP/coarse.tif"
		gdalwarp -q -overwrite -te "$GW" "$GS" "$GE" "$GN" -tr "$FINE" "$FINE" -r cubicspline -multi -wo NUM_THREADS="$JOBS" \
			-co COMPRESS=DEFLATE -co TILED=YES "$TMP/coarse.tif" "$TMP/smooth.tif"
		rm -f "$TMP/coarse.tif"
	fi
	for raster in "$TMP/contour_grid.tif" "$TMP/smooth.tif"; do
		# shellcheck disable=SC2086
		if [ -f "$raster" ]; then gdal_rasterize -q -burn 0 $LAND_LAYER_ARGS "$TMP/land.gpkg" "$raster"; fi
	done

	# levels ascending as gdal_contour wants them: -11000 ... -2
	levels() { echo "$LEVELS" | tr ',' '\n' | sort -rn | awk '{printf "%s ", -$1}'; }
	step "contours at $LEVELS m"
	CONTOUR_RASTER="$TMP/contour_grid.tif"
	[ ! -f "$TMP/smooth.tif" ] || CONTOUR_RASTER="$TMP/smooth.tif"
	# shellcheck disable=SC2086
	gdal_contour -q -a elev -fl $(levels) "$CONTOUR_RASTER" "$TMP/contours.gpkg"
	contours_in="$TMP/contours.gpkg"
	# Contours may enter the shore: the land is 0 m in the raster, so a shallow line between the
	# last water cell and the first land cell may fall inside the land polygon. That is accepted
	# (the style draws the land/beach over it); CLIP_CONTOURS=1 is only for an explicit experiment.
	if [ -n "$CLIP_CONTOURS" ]; then
		step "cut the contours by the land (CLIP_CONTOURS=1)"
		python3 "$HERE/clip_contours_land.py" "$TMP/contours.gpkg" "$TMP/land.gpkg" "$TMP/contours_wet.gpkg" \
			--layer contour || exit 1
		contours_in="$TMP/contours_wet.gpkg"
	fi
	step "filter and simplify"
	python3 "$HERE/depth_contours_filter.py" "$contours_in" "$TMP/depth.fgb" --cell "$FINE" --min-ring-cells "$MIN_RING_CELLS" \
		--simplify "$CONTOUR_SIMPLIFY" ${SIMPLIFY_TOPOLOGY_OPT[@]+"${SIMPLIFY_TOPOLOGY_OPT[@]}"} --bbox "$W" "$S" "$E" "$N"
	if [ "$(ogrinfo -so -al "$TMP/depth.fgb" | awk -F': ' '/Feature Count/{print $2}')" = 0 ]; then
		step "no contours in $NAME"
	else
		step "contours osm"
		python3 "$V4/ogr2osm.py" -f --max-segment="$MAX_SEGMENT" -t "$V4/translations/contours_depth.py" -o "$TMP/$NAME.osm" "$TMP/depth.fgb" >/dev/null
		gzip -f "$TMP/$NAME.osm"
		mv "$TMP/$NAME.osm.gz" "$OUT/$NAME.osm.gz"
		mv "$TMP/depth.fgb" "$OUT/$NAME.fgb"
		if [ -n "$MAP_CREATOR" ]; then
			step "contours obf"
			o=$(obf "$OUT/$NAME.osm.gz"); OBFS+=("$o")
		fi
	fi
fi

# overview: the levels of 200 m and deeper from the grid averaged to a coarse cell, for the zooms below the contours
OVERVIEW_LEVELS=$(echo "$LEVELS" | tr ',' '\n' | awk '$1 >= 200 && $1 % 200 == 0' | sort -rn | awk '{printf "%s ", -$1}')
if [ -n "$OVERVIEW" ] && [ -n "$OVERVIEW_LEVELS" ]; then
	ov_cell=${OVERVIEW%%:*}
	step "overview contours every 200 m, $ov_cell deg cells, zooms ${OVERVIEW#*:}"
	gdalwarp -q -overwrite -te "$W" "$S" "$E" "$N" -tr "$ov_cell" "$ov_cell" -r average -ot Float32 -srcnodata nan \
		-dstnodata nan "$TMP/grid.tif" "$TMP/overview.tif"
	# shellcheck disable=SC2086
	gdal_rasterize -q -burn 0 $LAND_LAYER_ARGS "$TMP/land.gpkg" "$TMP/overview.tif"
	# shellcheck disable=SC2086
	gdal_contour -q -a elev -fl $OVERVIEW_LEVELS "$TMP/overview.tif" "$TMP/overview.gpkg"
	overview_simplify=${SIMPLIFY:-$(python3 -c "print(float('$ov_cell') / 2)")}
	python3 "$HERE/depth_contours_filter.py" "$TMP/overview.gpkg" "$TMP/overview.fgb" --cell "$ov_cell" \
		--min-ring-cells "$MIN_RING_CELLS" --simplify "$overview_simplify" \
		${SIMPLIFY_TOPOLOGY_OPT[@]+"${SIMPLIFY_TOPOLOGY_OPT[@]}"}
	if [ "$(ogrinfo -so -al "$TMP/overview.fgb" | awk -F': ' '/Feature Count/{print $2}')" != 0 ]; then
		python3 "$V4/ogr2osm.py" -f --max-segment="$MAX_SEGMENT" -t "$V4/translations/contours_depth.py" -o "$TMP/${NAME}_overview.osm" \
			"$TMP/overview.fgb" >/dev/null
		gzip -f "$TMP/${NAME}_overview.osm"
		mv "$TMP/${NAME}_overview.osm.gz" "$OUT/${NAME}_overview.osm.gz"
		if [ -n "$MAP_CREATOR" ]; then
			o=$(obf "$OUT/${NAME}_overview.osm.gz" "${OVERVIEW#*:}"); OBFS+=("$o")
		fi
	fi
	rm -f "$TMP/overview.tif" "$TMP/overview.gpkg" "$TMP/overview.fgb"
fi

# fill: "shallower than L" for L = 0, 2, 5, 10 m from the same raster as every contour, only where the fill grid
# has data (not from the rest of GRID); depth_areas_osm.py --nested makes bands
if [ -n "$FILL" ]; then
	step "depth areas where $(basename "$fill_grid") has data"
	fill_src=$fill_grid; [ -f "$TMP/fill_datum.tif" ] && fill_src="$TMP/fill_datum.tif"
	# land is 0 m in the contour raster so that the lines run along the coast; for the class above
	# 0 m (dries) the land is no data: the rasterized land cells outside the exact coastline would
	# otherwise become a fake 0 m strip after the land is cut
	if [ -n "${CONTOUR_RASTER:-}" ] && [ -f "$CONTOUR_RASTER" ]; then
		cp "$CONTOUR_RASTER" "$TMP/areas_grid.tif"
		# shellcheck disable=SC2086
		gdal_rasterize -q -burn nan $LAND_LAYER_ARGS "$TMP/land.gpkg" "$TMP/areas_grid.tif"
		# A narrow gap between the survey and the land (a sandbank, a cell whose centre is land) is
		# filled before the 0 m line and the bands: the line then closes, the drying face does not
		# merge with the 0-2 m water, and the cell is not cut out as a rectangle of open sea.
		if [ "${BAND_HOLES:-0}" != 0 ]; then
			gdal_fillnodata.py -q -md "$BAND_HOLES" "$TMP/areas_grid.tif" "$TMP/areas_grid_fill.tif" || true
		fi
	fi
	# shallower than 0 m dries (class -1), than 2 m is 0-2 (0), than 5 m is 2-5 (2), than 10 m is 5-10 (5)
	raster_areas() {
		local level_class level class raster size gt
		for level_class in "$@"; do
			level=${level_class%%:*}; class=${level_class#*:}
			raster="${CONTOUR_RASTER:-$TMP/contour_grid.tif}"
			[ "$level" != 0 ] || [ ! -f "$TMP/areas_grid.tif" ] || raster="$TMP/areas_grid.tif"
			if [ ! -f "$raster" ]; then
				[ -f "$TMP/fill_cut.tif" ] || warp "$fill_src" average "$TMP/fill_cut.tif"
				raster="$TMP/fill_cut.tif"
			fi
			# the fill grid on the cells of the raster, added x 0: nan outside the fill grid, the raster's value inside
			size=$(gdalinfo -json "$raster" | python3 -c 'import json,sys; print(*json.load(sys.stdin)["size"])')
			gt=$(gdalinfo -json "$raster" | python3 -c 'import json,sys; print(",".join(map(repr, json.load(sys.stdin)["geoTransform"])))')
			if [ ! -f "$TMP/coverage_${size// /_}.tif" ]; then
				# shellcheck disable=SC2086
				gdalwarp -q -overwrite -t_srs EPSG:4326 -te "$GW" "$GS" "$GE" "$GN" -ts $size -r near -ot Float32 -dstnodata nan \
					"${CUT[@]}" "$fill_src" "$TMP/coverage_${size// /_}.tif"
			fi
			cat > "$TMP/fill_level.vrt" <<-VRT
			<VRTDataset rasterXSize="${size% *}" rasterYSize="${size#* }"><SRS>EPSG:4326</SRS><GeoTransform>$gt</GeoTransform>
			<VRTRasterBand dataType="Float32" band="1" subClass="VRTDerivedRasterBand"><NoDataValue>nan</NoDataValue>
			<PixelFunctionType>sum</PixelFunctionType><PixelFunctionArguments propagateNoData="true"/>
			<SimpleSource><SourceFilename relativeToVRT="0">$raster</SourceFilename><SourceBand>1</SourceBand></SimpleSource>
			<ComplexSource><SourceFilename relativeToVRT="0">$TMP/coverage_${size// /_}.tif</SourceFilename><SourceBand>1</SourceBand><ScaleRatio>0</ScaleRatio></ComplexSource>
			</VRTRasterBand></VRTDataset>
			VRT
			# the band above the level (the upper level is out of reach); an older GDAL also writes the band below it
			rm -f "$TMP/band.gpkg"
			gdal_contour -q -p -amin emin -amax emax -fl "-$level" 100000 "$TMP/fill_level.vrt" "$TMP/band.gpkg"
			ogr2ogr -q -simplify "$AREA_SIMPLIFY" -f GPKG -append -nln areas "$TMP/areas.gpkg" "$TMP/band.gpkg" \
				-sql "SELECT geom, CAST($class AS REAL) AS mindepth FROM contour WHERE emin > -$level - 0.001 AND emax > -$level + 0.001"
		done
	}
	if [ -n "$FILL_BANDS" ] && [ -f "$OUT/$NAME.fgb" ]; then
		# the bands are the faces between the map's own water outline and 2/5/10 m lines: a band edge
		# and its isobath share every vertex, unlike a band traced along the raster cells
		band_split=(); [ "${BAND_SPLIT:-0}" != 0 ] && band_split=(--split)
		band_contours="$OUT/$NAME.fgb"; band_levels=()
		if [ -n "${BAND_DRY:-}" ] && [ -f "$TMP/areas_grid.tif" ]; then
			# drying banks above 0 m: the 0 m line goes to the bands only, the published contours
			# keep their levels (a 0 m contour type does not exist in the style)
			dry_raster="$TMP/areas_grid.tif"
			[ ! -f "$TMP/areas_grid_fill.tif" ] || dry_raster="$TMP/areas_grid_fill.tif"
			gdal_contour -q -a depth -fl 0 "$dry_raster" "$TMP/dry.gpkg"
			cp "$OUT/$NAME.fgb" "$TMP/bands.fgb"
			ogr2ogr -q -f FlatGeobuf -append -nln depth_contours "$TMP/bands.fgb" "$TMP/dry.gpkg"
			band_contours="$TMP/bands.fgb"; band_levels=(--levels 0 2 5 10)
		fi
		band_raster="${CONTOUR_RASTER:-$TMP/contour_grid.tif}"
		[ ! -f "$TMP/areas_grid_fill.tif" ] || band_raster="$TMP/areas_grid_fill.tif"
		python3 "$HERE/depth_bands_from_contours.py" "$band_contours" - "$TMP/areas.gpkg" \
			--land "$TMP/land.gpkg" --raster "$band_raster" \
			--cell "$BAND_CELL" --snap "$BAND_SNAP" --join "$BAND_JOIN" "${band_levels[@]}" "${band_split[@]}" \
			--bbox "$W" "$S" "$E" "$N" 2>&1 | grep -v numpy
		rm -f "$TMP/dry.gpkg" "$TMP/bands.fgb" "$TMP/areas_grid_fill.tif"
		# a drying patch of one or two cells of the grid is below the resolution of the survey: its
		# 0 m line is a small quadrilateral with no other line around it, so it reads as a stray
		# green box on the beach rather than as a charted dry. The patch joins the surrounding band
		if [ -n "${DRY_MIN_AREA:-}" ] && [ -f "$TMP/areas.gpkg" ]; then
			step "drop drying patches smaller than $DRY_MIN_AREA square degrees"
			python3 - "$TMP/areas.gpkg" "$DRY_MIN_AREA" <<-'PY'
				import sys
				from osgeo import ogr
				path, limit = sys.argv[1], float(sys.argv[2])
				ds = ogr.Open(path, 1)
				layer = ds.GetLayerByName('areas')
				drop = [f.GetFID() for f in layer
				        if int(f.GetField('mindepth')) == -1 and f.GetGeometryRef().Area() < limit]
				for fid in drop:
				    layer.DeleteFeature(fid)
				ds = None
				print('  %d drying patches dropped' % len(drop))
			PY
		fi
		# the faces start at 0 m, so the drying banks above 0 m are still taken from the raster
		[ -z "${AREA_DRY:-}" ] || raster_areas 0:-1
	elif [ -n "$FILL_BANDS" ]; then
		# no contour line at all: only water shallower than 2 m can be here, the cell grid is enough
		python3 "$HERE/depth_class_fill.py" "$fill_src" "$TMP/areas.gpkg" --bbox "$GW" "$GS" "$GE" "$GN" \
			--cell "${FILL_CLASS:-0.0010416666667}" 2>&1 | grep -v numpy
	elif [ -n "$FILL_CLASS" ]; then
		python3 "$HERE/depth_class_fill.py" "$fill_src" "$TMP/areas.gpkg" --bbox "$GW" "$GS" "$GE" "$GN" \
			--cell "$FILL_CLASS" 2>&1 | grep -v numpy
	else
		raster_areas 0:-1 2:0 5:2 10:5
	fi
	rm -f "$TMP"/coverage_*.tif "$TMP/fill_level.vrt" "$TMP/fill_cut.tif" "$TMP/band.gpkg" "$TMP/areas_grid.tif"
	if [ -f "$TMP/areas.gpkg" ]; then
		area_exclude=()
		area_src="${AREA_EXCLUDE:-$EXCLUDE}"
		if [ -n "$area_src" ]; then
			IFS=, read -ra ex_files <<< "$area_src"
			for ex in "${ex_files[@]}"; do area_exclude+=(--exclude "$ex"); done
		fi
		area_nested=(--nested); [ -n "$FILL_CLASS$FILL_BANDS" ] && area_nested=()
		area_water=(); [ -f "$TMP/water.gpkg" ] && area_water=(--water "$TMP/water.gpkg")
		# Every tile OSM of one map section is read together, so their ids must not overlap: the
		# relation of one tile must not replace the relation of another. The tile name ends with the
		# two tile indices; a step of 10 million ids per tile keeps nodes, ways and relations apart.
		area_first=700000000
		if [[ "$NAME" =~ _([0-9]{2})_([0-9]{2})$ ]]; then
			area_first=$(( 700000000 + (10#${BASH_REMATCH[1]} * 100 + 10#${BASH_REMATCH[2]}) * 10000000 ))
		fi
		python3 "$HERE/depth_areas_osm.py" "$TMP/areas.gpkg" "$OUT/${NAME}_areas.osm.gz" --layer areas --field mindepth \
			"${area_nested[@]}" --land "$TMP/land.gpkg" "${area_exclude[@]}" "${area_water[@]}" --bbox "$W" "$S" "$E" "$N" \
			--first-id "$area_first" --simplify "$AREA_SIMPLIFY" --max-segment "$MAX_SEGMENT" 2>&1 | grep -v numpy
		if [ -n "$MAP_CREATOR" ] && [ "$(zcat < "$OUT/${NAME}_areas.osm.gz" | grep -c -m1 '<way')" != 0 ]; then
			o=$(obf "$OUT/${NAME}_areas.osm.gz"); OBFS+=("$o")
		fi
	fi
	rm -f "$TMP/fill_datum.tif" "$TMP/areas.gpkg"
fi
rm -f "$TMP/contour_grid.tif" "$TMP/smooth.tif"

if [ -n "$TIERS" ]; then
	# land as nodata, so that averages are over water only
	# shellcheck disable=SC2086
	gdal_rasterize -q -burn "$LAND_NODATA" $LAND_LAYER_ARGS "$TMP/land.gpkg" "$TMP/grid.tif"
	gdalwarp -q -overwrite -srcnodata "$LAND_NODATA" -dstnodata nan -co COMPRESS=DEFLATE -co TILED=YES \
		"$TMP/grid.tif" "$TMP/water.tif"
	exclude "$TMP/water.tif"
	# a point is a sounding: it must not stand on an interpolated value
	POINTS_RASTER="$TMP/water.tif"
	if [ -n "$INTERP" ]; then
		step "no depth point on the interpolated cells"
		python3 "$HERE/depth_mask_raster.py" "$TMP/water.tif" "$TMP/water_points.tif" ${INTERP//,/ } 2>&1 | grep -v numpy
		POINTS_RASTER="$TMP/water_points.tif"
	fi
	i=0
	for tier in $TIERS; do
		i=$((i + 1)); spacing=${tier%%:*}; zooms=${tier#*:}
		step "points every $spacing deg from zoom $zooms"
		# per spacing cell the shoalest water cell at its own position and thinned where the bottom is even, as on
		# charts (not a regular grid)
		osm="$OUT/${NAME}_points$i.osm.gz"
		python3 "$HERE/depth_points_osm.py" "$POINTS_RASTER" "$osm" --bbox "$W" "$S" "$E" "$N" --shoalest "$spacing" --thin \
			--first-id $((i * 100000000))
		if [ "$(zcat < "$osm" | grep -c -m1 '<node')" = 0 ]; then
			rm -f "$osm"; continue
		fi
		if [ -n "$MAP_CREATOR" ]; then
			o=$(obf "$osm" "$zooms"); OBFS+=("$o")
		fi
	done
fi

if [ -n "$MAP_CREATOR" ]; then
	for e in ${ENC_OSM[@]+"${ENC_OSM[@]}"}; do
		z=${e#*:}; o=$(obf "${e%%:*}" "$z"); OBFS+=("$o")
	done
	if [ -n "$ENC_AREAS" ]; then o=$(obf "$ENC_AREAS"); OBFS+=("$o"); fi
	if [ ${#OBFS[@]} -eq 0 ]; then
		rm -rf "$TMP"; step "no depth data in $NAME, nothing written"; exit 0
	fi
	step "merge ${#OBFS[@]} map sections"
	merge "$OUT/$FULL_NAME.depth.obf" "${OBFS[@]}"
fi
rm -rf "$TMP"
step "done: $(cd "$OUT" && du -h "$FULL_NAME".* "$NAME".* "$NAME"_points* "$NAME"_overview* 2>/dev/null | sort -u -k2 | awk '{printf "%s (%s) ", $2, $1}')"
