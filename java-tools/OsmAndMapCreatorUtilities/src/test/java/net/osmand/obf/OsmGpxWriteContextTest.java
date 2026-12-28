package net.osmand.obf;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.io.RandomAccessFile;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import net.osmand.binary.BinaryMapIndexReader;
import net.osmand.data.Amenity;
import net.osmand.shared.gpx.GpxFile;
import net.osmand.shared.gpx.primitives.Track;
import net.osmand.shared.gpx.primitives.TrkSegment;
import net.osmand.shared.gpx.primitives.WptPt;

public class OsmGpxWriteContextTest {

	@Rule
	public TemporaryFolder folder = new TemporaryFolder();

	@Test
	public void namedTracksBecomeMembersOfSuperTrack() throws Exception {
		GpxFile gpx = new GpxFile("test");
		addTrack(gpx, "Stage A", 10, 1);
		addTrack(gpx, "Stage B", 11, 3);
		addTrack(gpx, null, 12, 1);
		addTrack(gpx, null, 13, 1);
		WptPt wpt = new WptPt();
		wpt.setLat(48);
		wpt.setLon(10);
		wpt.setName("Start");
		gpx.addPoint(wpt);

		List<Amenity> amenities = generate(gpx);

		Amenity superTrack = null;
		Map<String, Amenity> members = new TreeMap<>();
		for (Amenity a : amenities) {
			if (a.isSuperRoute()) {
				assertNull(superTrack);
				superTrack = a;
			} else if (a.isRouteTrack()) {
				members.put(a.getRouteId(), a);
			}
		}
		assertEquals("route", superTrack.getName());
		assertFalse(superTrack.isRouteTrack());
		String[] memberIds = superTrack.getAdditionalInfo(Amenity.ROUTE_MEMBERS_IDS).split(" ");
		assertEquals(3, memberIds.length);
		assertEquals(Set.of(memberIds), members.keySet());
		assertEquals("Stage A", members.get(memberIds[0]).getName());
		assertEquals("Stage B", members.get(memberIds[1]).getName());
		assertEquals("route", members.get(memberIds[2]).getName());
		double distanceA = distance(members.get(memberIds[0]));
		double distanceB = distance(members.get(memberIds[1]));
		assertEquals(3, distanceB / distanceA, 0.1);
		assertTrue(distance(superTrack) > distanceA + distanceB);
		for (Amenity a : amenities) {
			if (a.isRoutePoint()) {
				assertEquals(superTrack.getRouteId(), a.getRouteId());
			}
		}
	}

	@Test
	public void singleNamedTrackStaysOneRoute() throws Exception {
		GpxFile gpx = new GpxFile("test");
		addTrack(gpx, "Stage A", 10, 1);
		addTrack(gpx, null, 12, 1);

		Set<String> routeIds = new HashSet<>();
		for (Amenity a : generate(gpx)) {
			assertFalse(a.isSuperRoute());
			routeIds.add(a.getRouteId());
		}
		assertEquals(1, routeIds.size());
	}

	private double distance(Amenity amenity) {
		return Double.parseDouble(amenity.getAdditionalInfo("distance"));
	}

	private void addTrack(GpxFile gpx, String name, double lon, int length) {
		Track track = new Track();
		track.setName(name);
		TrkSegment segment = new TrkSegment();
		for (int i = 0; i <= 10 * length; i++) {
			WptPt point = new WptPt();
			point.setLat(48);
			point.setLon(lon + i * 0.01);
			segment.getPoints().add(point);
		}
		track.getSegments().add(segment);
		gpx.getTracks().add(track);
	}

	private List<Amenity> generate(GpxFile gpx) throws Exception {
		OsmGpxWriteContext.QueryParams qp = new OsmGpxWriteContext.QueryParams();
		qp.osmFile = folder.newFile("route.osm");
		File obf = new File(folder.getRoot(), "route.obf");
		new OsmGpxWriteContext(qp).writeObf(Map.of("route.gpx", gpx), null, folder.newFolder("tmp"), "route", obf);
		BinaryMapIndexReader reader = new BinaryMapIndexReader(new RandomAccessFile(obf, "r"), obf);
		try {
			return new ArrayList<>(reader.searchPoi(BinaryMapIndexReader.buildSearchPoiRequest(
					0, Integer.MAX_VALUE, 0, Integer.MAX_VALUE, -1,
					BinaryMapIndexReader.ACCEPT_ALL_POI_TYPE_FILTER, null)));
		} finally {
			reader.close();
		}
	}
}
