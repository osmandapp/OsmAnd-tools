package net.osmand.obf.preparation;

import static org.junit.Assert.assertEquals;

import java.io.File;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import org.junit.Test;

import net.osmand.IProgress;
import net.osmand.binary.BinaryMapIndexReader;
import net.osmand.data.Amenity;

public class IndexPoiCreatorCantoneseTest {

	private static String osm(double lat, double lon) {
		return "<?xml version='1.0' encoding='UTF-8'?>\n<osm version=\"0.6\">\n"
				+ node(lat, lon, 1, "人和荳品廠", "") + node(lat, lon, 2, "天后廟", "<tag k=\"name:en\" v=\"Tin Hau Temple\"/>")
				+ node(lat, lon, 3, "南堂", "<tag k=\"name:yue-Latn\" v=\"Nam Tong\"/>") + node(lat, lon, 4, "中華廣場 China Plaza", "")
				+ "</osm>\n";
	}

	@Test
	public void hongKongAndMacaoUseCantonese() throws Exception {
		String expected = "{中華廣場 China Plaza=China Plaza, 人和荳品廠=Yan Wo Tau Pan Chong, "
				+ "南堂=Nam Tong, 天后廟=Tin Hau Temple}";
		assertEquals(expected, englishNames("Hong-kong_asia", 22.3, 114.17).toString());
		assertEquals(expected, englishNames("Macao_asia", 22.19, 113.545).toString());
	}

	@Test
	public void guangdongKeepsPinyin() throws Exception {
		assertEquals("rén hé dòu pĭn chăng", englishNames("China_guangdong_asia", 23.12, 113.3).get("人和荳品廠"));
	}

	private static String node(double lat, double lon, int id, String name, String tags) {
		return "<node id=\"" + id + "\" version=\"1\" lat=\"" + (lat + id * 0.001) + "\" lon=\"" + lon + "\">"
				+ "<tag k=\"amenity\" v=\"cafe\"/><tag k=\"name\" v=\"" + name + "\"/>" + tags + "</node>\n";
	}

	private static Map<String, String> englishNames(String region, double lat, double lon) throws Exception {
		File dir = Files.createTempDirectory("cantonese").toFile();
		File source = new File(dir, region + ".osm");
		Files.writeString(source.toPath(), osm(lat, lon), StandardCharsets.UTF_8);
		IndexCreatorSettings settings = new IndexCreatorSettings();
		settings.indexPOI = true;
		IndexCreator creator = new IndexCreator(dir, settings);
		creator.setRegionName(region);
		creator.setMapFileName(region + "_2.obf");
		creator.generateIndexes(source, IProgress.EMPTY_PROGRESS, null, null, null, null);
		File obf = new File(dir, region + "_2.obf");
		Map<String, String> names = new TreeMap<>();
		try (RandomAccessFile raf = new RandomAccessFile(obf, "r")) {
			BinaryMapIndexReader reader = new BinaryMapIndexReader(raf, obf);
			List<Amenity> amenities = reader.searchPoi(BinaryMapIndexReader.buildSearchPoiRequest(
					0, Integer.MAX_VALUE, 0, Integer.MAX_VALUE, -1, BinaryMapIndexReader.ACCEPT_ALL_POI_TYPE_FILTER, null));
			for (Amenity a : amenities) {
				names.put(a.getName(), a.getEnName(false));
			}
			reader.close();
		}
		return names;
	}
}
