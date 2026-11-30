package net.osmand.obf.preparation;

import static org.junit.Assert.assertEquals;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import net.osmand.IProgress;
import net.osmand.binary.BinaryMapIndexReader;
import net.osmand.binary.BinaryMapPoiReaderAdapter.PoiRegion;
import net.osmand.binary.BinaryMapPoiReaderAdapter.PoiSubType;
import net.osmand.util.Algorithms;

/**
 * Alternative names of brand values written by the OBF writer: an OBF is generated from 47 POIs and the
 * "wikidata id;alternative names" of each top_index_brand value is read back as the apps read it.
 */
public class IndexPoiCreatorAltNamesTest {

	private static File dir;
	// top_index_brand value -> "Q1997334;Belarusbank"
	private static Map<String, String> brandNames;

	private static long id = 1;

	private static void poi(StringBuilder osm, int count, String... tags) {
		for (int i = 0; i < count; i++) {
			long nodeId = id++;
			osm.append("<node id=\"").append(nodeId).append("\" version=\"1\" lat=\"")
					.append(53.9 + nodeId * 0.001).append("\" lon=\"27.56\">\n");
			for (int t = 0; t < tags.length; t += 2) {
				osm.append(" <tag k=\"").append(tags[t]).append("\" v=\"").append(tags[t + 1]).append("\"/>\n");
			}
			osm.append("</node>\n");
		}
	}

	@BeforeClass
	public static void generateObf() throws Exception {
		StringBuilder osm = new StringBuilder("<?xml version='1.0' encoding='UTF-8'?>\n<osm version=\"0.6\">\n");
		// Беларусбанк: 10 ATMs named in 3 languages, node 1121996594 with name:ru=Банкомат, and node 1121996765
		// without a name (named from brand by the parser) with name:ru=Банкомат, name:be=Банкамат
		poi(osm, 10, "amenity", "atm", "brand", "Беларусбанк", "brand:wikidata", "Q1997334",
				"name", "Беларусбанк", "name:ru", "Беларусбанк", "name:be", "Беларусбанк", "name:en", "Belarusbank");
		poi(osm, 1, "amenity", "atm", "brand", "Беларусбанк", "brand:wikidata", "Q1997334",
				"name", "Беларусбанк", "name:ru", "Банкомат", "name:en", "Belarusbank");
		poi(osm, 1, "amenity", "atm", "brand", "Беларусбанк", "brand:wikidata", "Q1997334",
				"name:ru", "Банкомат", "name:be", "Банкамат");
		// Sparkasse: the same with German ATMs
		poi(osm, 8, "amenity", "atm", "brand", "Sparkasse", "brand:wikidata", "Q13601825",
				"name", "Sparkasse", "name:de", "Sparkasse", "name:en", "Sparkasse");
		poi(osm, 2, "amenity", "atm", "brand", "Sparkasse", "brand:wikidata", "Q13601825",
				"name", "Sparkasse", "name:de", "Geldautomat");
		// PostNL: a point inside a Bruna shop carries the shop name
		poi(osm, 6, "amenity", "post_office", "brand", "PostNL", "brand:wikidata", "Q5921598",
				"name", "PostNL", "name:nl", "PostNL");
		poi(osm, 1, "amenity", "post_office", "brand", "PostNL", "brand:wikidata", "Q5921598",
				"name", "PostNL", "name:nl", "Bruna");
		// Белпошта: Почта is a part of the value, not its spelling
		poi(osm, 5, "amenity", "post_office", "brand", "Белпошта", "brand:wikidata", "Q2662336",
				"name", "Белпошта", "name:ru", "Белпочта", "name:en", "Belposhta");
		poi(osm, 1, "amenity", "post_office", "brand", "Белпошта", "brand:wikidata", "Q2662336",
				"name", "Белпошта", "name:ru", "Почта");
		// Åhléns: the Swedish name without diacritics on 1 POI stays
		poi(osm, 6, "shop", "department_store", "brand", "Åhléns", "brand:wikidata", "Q270851",
				"name", "Åhléns", "name:en", "Åhléns");
		poi(osm, 1, "shop", "department_store", "brand", "Åhléns", "brand:wikidata", "Q270851",
				"name", "Åhléns", "name:en", "Ahlens");
		// no brand:wikidata: no alternative names
		poi(osm, 5, "shop", "bakery", "brand", "Bakker Bart", "name", "Bakker Bart", "name:en", "Baker Bart");
		osm.append("</osm>\n");

		dir = Files.createTempDirectory("alt-names").toFile();
		File source = new File(dir, "Brands.osm");
		Files.writeString(source.toPath(), osm, StandardCharsets.UTF_8);
		IndexCreatorSettings settings = new IndexCreatorSettings();
		settings.indexPOI = true;
		settings.indexMap = false;
		settings.indexAddress = false;
		settings.indexTransport = false;
		settings.indexRouting = false;
		IndexCreator creator = new IndexCreator(dir, settings);
		creator.setMapFileName("Brands.obf");
		creator.generateIndexes(source, IProgress.EMPTY_PROGRESS, null, null, null, null);
		brandNames = readTopIndexNames(new File(dir, "Brands.obf"), "top_index_brand");
	}

	private static Map<String, String> readTopIndexNames(File obf, String subType) throws IOException {
		Map<String, String> res = new TreeMap<>();
		BinaryMapIndexReader reader = new BinaryMapIndexReader(new RandomAccessFile(obf, "r"), obf);
		try {
			for (PoiRegion region : reader.getPoiIndexes()) {
				reader.initCategories(region);
				for (PoiSubType st : region.getSubTypes()) {
					if (st.name.equals(subType) && st.possibleValues != null) {
						for (int k = 0; k < st.possibleValues.size(); k++) {
							res.put(st.possibleValues.get(k), st.wikidataIds != null && k < st.wikidataIds.size()
									? st.wikidataIds.get(k) : "");
						}
					}
				}
			}
		} finally {
			reader.close();
		}
		return res;
	}

	@AfterClass
	public static void removeObf() {
		if (dir != null) {
			Algorithms.removeAllFiles(dir);
		}
	}

	@Test
	public void genericWordOfTwoPoisIsDropped() {
		assertEquals("Q1997334;Belarusbank", brandNames.get("Беларусбанк"));
	}

	@Test
	public void germanGenericWordOfTwoPoisIsDropped() {
		assertEquals("Q13601825", brandNames.get("Sparkasse"));
	}

	@Test
	public void otherShopIsDropped() {
		assertEquals("Q5921598", brandNames.get("PostNL"));
	}

	@Test
	public void partOfTheValueIsDropped() {
		assertEquals("Q2662336;Belposhta;Белпочта", brandNames.get("Белпошта"));
	}

	@Test
	public void spellingWithoutDiacriticsIsKept() {
		assertEquals("Q270851;Ahlens", brandNames.get("Åhléns"));
	}

	@Test
	public void valueWithoutWikidataHasNoAltNames() {
		assertEquals("", brandNames.get("Bakker Bart"));
	}

	@Test
	public void allBrandValuesAreWritten() {
		assertEquals(Set.of("Bakker Bart", "PostNL", "Sparkasse", "Åhléns", "Беларусбанк", "Белпошта"), brandNames.keySet());
	}
}
