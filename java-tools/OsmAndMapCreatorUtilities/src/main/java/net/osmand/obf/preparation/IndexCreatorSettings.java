package net.osmand.obf.preparation;

import net.osmand.data.Multipolygon;

import java.io.File;
import java.util.ArrayList;
import java.util.List;

public class IndexCreatorSettings {

	public boolean indexMap;
	public boolean indexPOI;
	public boolean indexTransport;
	public boolean indexAddress;
	public boolean indexRouting;
	public boolean addRegionTag = false;

	// use Sqlite in RAM instead of normal Sqlite (speeds up process but takes a lot of RAM)
	public boolean processInRam;
	
	public boolean wikiQrankFilter = false;

	// maximum tiles to use in RAM
	public int maxHeightTilesInRam = -1;

	// generate low level roads and maps
	public boolean generateLowLevel = true;

	// zoom smoothness for low level roads
	public int zoomWaySmoothness = 2;
	// map section zoom levels such as "13-" or "9-10;11-12", null for MapZooms.MAP_ZOOMS_DEFAULT
	public String mapZooms = null;

	// class of road curvature in the routing section: 0 - skip, 1 - default algorithm (RoadCurvature)
	public int routeCurvature = 1;

	// srtm data folder to amend roads with height profile (could be s3://, https:// url)
	public String srtmDataFolderUrl;

	// gtfs data for public transport
	public File gtfsData;

	// sqlite file with wiki_mapping(id bigint, lang text, title text);
	// mapping wikidata id <-> wikipedia articles
	public String wikidataMappingUrl;

	public String wikirankingMappingUrl;

	// lst file <tag>,<value> to index and store as poi category like default - (toilets, cafe)
	public String poiTopIndexUrl;

	// for example file with low emissions polygons
	public List<File> extraRelations = new ArrayList<>();

	// path to rendering_types.xml
	public String renderingTypesFile;

	// for seamarks generation
	public boolean keepOnlySeaObjects;

	// limit entities by multipolygon (used by srtm)
	public Multipolygon boundary;

	// adds additional info to house name
	public boolean houseNameAddAdditionalInfo = false;

	public boolean houseNumberPreferredOverName = true;

	// should be documented
	public boolean suppressWarningsForDuplicateIds = true;

	// make by default
	public boolean poiZipLongStrings = true;

	public int poiZipStringLimit = 100;

	// the key of the POI / address name index: the first N code points of a word (--chars-build-poi-nameindex,
	// --chars-build-addr-nameindex). The "did you mean" lookup of spatial search (SpatialTypoSuggestions.KEY_LETTERS
	// in OsmAnd-java) tries typos in the first KEY_LETTERS letters only, so it must be at least the longer of the two
	public int charsToBuildPoiNameIndex = 4;

	public int charsToBuildPoiIdNameIndex = 8; // 0 to not create index at all

	public int charsToBuildAddressNameIndex = 4;

	// download name of the map whose language group chooses the keys of names, null for the region name
	public String nameIndexMapName;

	public boolean keepOnlyRouteRelationObjects;

	public boolean indexMultipolygon = true;

	// OSM Live diffs are generated from partial extracts (changed objects with members and parent
	// relations only), so a same-name place node inside a changed boundary relation may be absent
	// from the file; relation label points would then duplicate labels from the base map
	public boolean skipRelationLabelPoints = false;

	public boolean indexByProximity = true;

	public boolean ignorePropagate = false;

	public boolean indexRouteRelations = true;

	public boolean poiGeocodingEnable = true; // enable detecting address for poi if possible

	public boolean poiGeocodingPrecise = false; // to house number

    public boolean indexCountryRegions = false;

	public String getString(String key) {
		// IndexCreator.INDEX_LO_LEVEL_WAYS
		String k = key.substring(key.indexOf('.')+1).toLowerCase().replace(' ', ' ');
		return k;
	}
}
