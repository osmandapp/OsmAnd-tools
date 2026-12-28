package net.osmand.obf;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.junit.Test;

import net.osmand.shared.gpx.GpxFile;
import net.osmand.shared.gpx.primitives.Track;
import net.osmand.shared.gpx.primitives.TrkSegment;
import net.osmand.shared.gpx.primitives.WptPt;

public class GpxCollectionStyleTest {

	private static final String RED = "#ff0000";

	@Test
	public void numberIsTakenFromNumberedNames() {
		assertEquals(Arrays.asList("1", "10", "15"), refs("TET_NMK-01_20250809", "TET_NMK-10-GR-E_20250809",
				"TET_NMK-15-SRB_202350809"));
		assertEquals(Arrays.asList("6", "15"), refs("EuroVelo 6 - Atlantic", "EuroVelo 15 - Rhine"));
	}

	@Test
	public void namesWithoutClearNumberHaveNoRef() {
		assertEquals(Arrays.asList(null, null), refs("2023-02-18_23-09_Sat", "2023-04-02_14-20_Sun"));
		assertEquals(Arrays.asList(null, null), refs("Track 2023-02-18", "Track 2023-04-02"));
		assertEquals(Arrays.asList(null, null), refs("Via Alpina Stage 56", "Schoenberg - Steg"));
		assertEquals(Arrays.asList(null, null, null), refs("Day 1 a", "Day 1 b", "Day 2"));
		assertEquals(Arrays.asList(null, null), refs("95", "197"));
	}

	@Test
	public void singleTrackIsNotStyled() {
		GpxFile result = apply(gpx(null, "Stage 1")).get(0);
		assertTrue(result.getExtensionsToRead().isEmpty());
	}

	@Test
	public void namedTracksAreSplitAndHaveDifferentColors() {
		GpxFile source = gpx(null, "a", "b", "c", "d", "e", "f");
		source.addPoint(new WptPt(42.0, 21.0));
		List<GpxFile> result = apply(source);
		assertEquals(7, result.size());
		assertEquals(6, result.stream().limit(6).map(GpxCollectionStyleTest::color).distinct().count());
		assertTrue(result.stream().limit(6).allMatch(file -> file.getTracks().size() == 1));
		assertTrue(result.get(6).getTracks().isEmpty());
		assertEquals(1, result.get(6).getPointsList().size());
	}

	@Test
	public void tracksWithSameNameStayTogether() {
		GpxCollectionStyle style = new GpxCollectionStyle();
		GpxFile source = gpx(null, "a", "a");
		style.addFile("a.gpx", "a", source);
		style.addFile("b.gpx", "b", gpx(null, "b"));
		List<GpxFile> result = style.applyStyle("a.gpx", source);
		assertEquals(1, result.size());
		assertEquals(2, result.get(0).getTracks().size());
	}

	@Test
	public void onlySameColorOfWholeFileIsReplaced() {
		List<GpxFile> same = apply(gpx(RED, "a", "b"));
		assertNotEquals(color(same.get(0)), color(same.get(1)));
		GpxFile mixed = gpx(RED, "d", "e");
		mixed.getTracks().get(1).setColor(0xff0000ff);
		assertNull(color(apply(mixed).get(0)));
		GpxFile fileColor = gpx(null, "d", "e");
		fileColor.getExtensionsToWrite().put("color", RED);
		assertEquals(RED, color(apply(fileColor).get(1)));
	}

	private static String color(GpxFile gpxFile) {
		return gpxFile.getExtensionsToRead().get("color");
	}

	private static List<GpxFile> apply(GpxFile gpxFile) {
		GpxCollectionStyle style = new GpxCollectionStyle();
		style.addFile("a.gpx", "a", gpxFile);
		return style.applyStyle("a.gpx", gpxFile);
	}

	private static List<String> refs(String... names) {
		List<String> refs = new ArrayList<>();
		for (GpxFile gpxFile : apply(gpx(null, names))) {
			refs.add(gpxFile.getExtensionsToRead().get("ref"));
		}
		return refs;
	}

	private static GpxFile gpx(String color, String... names) {
		GpxFile gpxFile = new GpxFile("test");
		for (String name : names) {
			Track track = new Track();
			track.setName(name);
			if (color != null) {
				track.setColor(0xffff0000);
			}
			TrkSegment segment = new TrkSegment();
			segment.getPoints().add(new WptPt(42.0, 21.0));
			segment.getPoints().add(new WptPt(42.01, 21.01));
			track.getSegments().add(segment);
			gpxFile.getTracks().add(track);
		}
		return gpxFile;
	}
}
