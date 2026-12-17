package net.osmand.obf.preparation;

import static org.junit.Assert.assertEquals;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;

import org.junit.Test;

import net.osmand.IProgress;
import net.osmand.binary.BinaryMapIndexReader;
import net.osmand.data.Amenity;

/**
 * The latin name of a POI in the name index is transliterated by the rules of the country of the map, as the apps
 * transliterate it: the Bulgarian post office "Поща 1271" (osmandapp/OsmAnd#22143) is found as "poshta" in a
 * Bulgarian map, and as "poshcha" only in other maps.
 */
public class IndexPoiCreatorRegionalTranslitTest {

	private static final String OSM = "<?xml version='1.0' encoding='UTF-8'?>\n<osm version=\"0.6\">\n"
			+ "<node id=\"1\" version=\"1\" lat=\"42.7507706\" lon=\"23.3181844\">\n"
			+ " <tag k=\"amenity\" v=\"post_office\"/>\n <tag k=\"name\" v=\"Поща 1271\"/>\n</node>\n"
			+ "<node id=\"2\" version=\"1\" lat=\"42.7517706\" lon=\"23.3191844\">\n"
			+ " <tag k=\"amenity\" v=\"kindergarten\"/>\n <tag k=\"name\" v=\"ДГ Щастливо детство\"/>\n</node>\n"
			+ "</osm>\n";

	@Test
	public void bulgarianMapIndexesOfficialRomanisation() throws Exception {
		File obf = generate("Bulgaria_europe");
		assertEquals("[Poshta 1271]", search(obf, "poshta"));
		assertEquals("[DG Shtastlivo detstvo]", search(obf, "shtastlivo"));
		assertEquals("[]", search(obf, "poshcha"));
	}

	@Test
	public void otherMapKeepsDefaultRomanisation() throws Exception {
		File obf = generate("Russia_moscow_europe");
		assertEquals("[Poshcha 1271]", search(obf, "poshcha"));
		assertEquals("[]", search(obf, "poshta"));
	}

	private static File generate(String region) throws Exception {
		File dir = Files.createTempDirectory("regional-translit").toFile();
		File source = new File(dir, region + ".osm");
		Files.writeString(source.toPath(), OSM, StandardCharsets.UTF_8);
		IndexCreatorSettings settings = new IndexCreatorSettings();
		settings.indexPOI = true;
		settings.indexMap = false;
		settings.indexAddress = false;
		settings.indexTransport = false;
		settings.indexRouting = false;
		IndexCreator creator = new IndexCreator(dir, settings);
		creator.setRegionName(region);
		creator.setMapFileName(region + "_2.obf");
		creator.generateIndexes(source, IProgress.EMPTY_PROGRESS, null, null, null, null);
		return new File(dir, region + "_2.obf");
	}

	// latin names of the POIs found by a latin query, as the apps show them
	private static String search(File obf, String query) throws IOException {
		List<String> names = new ArrayList<>();
		BinaryMapIndexReader reader = new BinaryMapIndexReader(new RandomAccessFile(obf, "r"), obf);
		try {
			List<Amenity> found = reader.searchPoiByName(BinaryMapIndexReader.buildSearchPoiRequest(0, 0, query,
					0, Integer.MAX_VALUE, 0, Integer.MAX_VALUE, null));
			for (Amenity a : found) {
				names.add(a.getName("en", true)); // the POI knows its map
			}
		} finally {
			reader.close();
		}
		names.sort(String::compareTo);
		return names.toString();
	}
}
