package net.osmand.server.api.services;

import static net.osmand.router.RouteExporter.OSMAND_ROUTER_V2;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.util.List;

import org.junit.Test;

import net.osmand.shared.gpx.GpxFile;
import net.osmand.shared.gpx.GpxTrackAnalysis;
import net.osmand.shared.gpx.primitives.Track;
import net.osmand.shared.gpx.primitives.TrkSegment;
import net.osmand.shared.gpx.primitives.WptPt;

public class TrackAnalyzerServiceTest {

	private static final double START_LAT = 50.45;
	private static final double LON = 30.53;
	private static final double LAT_STEP = 0.0013;
	private static final long START_TIME = 1_700_000_000_000L;
	private static final long TIME_STEP = 60_000L;
	private static final int POINTS = 40;
	private static final int A_IND = 3;
	private static final int B_IND = 27;

	@Test
	public void segmentFromTrackPointToTrackPoint() {
		TrkSegment track = createTrack();
		WptPt a = pointBetween(track, A_IND, 0);
		WptPt b = pointBetween(track, B_IND, 0);

		GpxTrackAnalysis analysis = analyze(findSegment(track, a, b));

		assertEquals("start time", time(A_IND, 0), analysis.getStartTime());
		assertEquals("end time", time(B_IND, 0), analysis.getEndTime());
		assertEquals("time span", (B_IND - A_IND) * TIME_STEP, analysis.getTimeSpan());
		assertEquals("min speed", minSpeed(track, A_IND, B_IND), analysis.getMinSpeed(), 0.01);
		assertEquals("distance", distance(A_IND, B_IND), analysis.getTotalDistance(), 1);
	}

	@Test
	public void segmentBetweenTrackPoints() {
		TrkSegment track = createTrack();
		WptPt a = pointBetween(track, A_IND, 0.25);
		WptPt b = pointBetween(track, B_IND, 0.25);

		TrkSegment segment = findSegment(track, a, b);
		GpxTrackAnalysis analysis = analyze(segment);

		assertEquals("start time", time(A_IND, 0.25), analysis.getStartTime());
		assertEquals("end time", time(B_IND, 0.25), analysis.getEndTime());
		assertEquals("time span", (B_IND - A_IND) * TIME_STEP, analysis.getTimeSpan());
		assertEquals("start speed", speedBetween(track, A_IND, 0.25), segment.getPoints().get(0).getSpeed(), 0.01);
		assertEquals("end speed", speedBetween(track, B_IND, 0.25), last(segment).getSpeed(), 0.01);
		assertTrue("min speed > 0", analysis.getMinSpeed() > 0);
		assertEquals("distance", distance(A_IND, B_IND), analysis.getTotalDistance(), 1);
	}

	private static TrkSegment createTrack() {
		TrkSegment s = new TrkSegment();
		for (int i = 0; i < POINTS; i++) {
			WptPt p = new WptPt(START_LAT + i * LAT_STEP, LON);
			p.setTime(time(i, 0));
			p.setSpeed(2.5f + (i % 5) * 0.7f);
			s.getPoints().add(p);
		}
		return s;
	}

	private static long time(int ind, double fraction) {
		return START_TIME + (long) ((ind + fraction) * TIME_STEP);
	}

	private static WptPt pointBetween(TrkSegment s, int ind, double fraction) {
		WptPt p = s.getPoints().get(ind);
		WptPt next = s.getPoints().get(ind + 1);
		return new WptPt(p.getLat() + fraction * (next.getLat() - p.getLat()), p.getLon() + fraction * (next.getLon() - p.getLon()));
	}

	private static float speedBetween(TrkSegment s, int ind, double fraction) {
		float speed = s.getPoints().get(ind).getSpeed();
		return speed + (float) (fraction * (s.getPoints().get(ind + 1).getSpeed() - speed));
	}

	private static float minSpeed(TrkSegment s, int from, int to) {
		float min = Float.MAX_VALUE;
		for (int i = from; i <= to; i++) {
			min = Math.min(min, s.getPoints().get(i).getSpeed());
		}
		return min;
	}

	private static float distance(int from, int to) {
		TrkSegment part = new TrkSegment();
		part.getPoints().addAll(createTrack().getPoints().subList(from, to + 1));
		return analyze(part).getTotalDistance();
	}

	private static WptPt last(TrkSegment s) {
		return s.getPoints().get(s.getPoints().size() - 1);
	}

	private static TrkSegment findSegment(TrkSegment track, WptPt a, WptPt b) {
		List<TrkSegment> segments = new TrackAnalyzerService().processSegments("track", track, a, b,
				TrackAnalyzerService.MIN_DIST_THRESHOLD);
		assertEquals("found segments", 1, segments.size());
		return segments.get(0);
	}

	private static GpxTrackAnalysis analyze(TrkSegment seg) {
		GpxFile g = new GpxFile(OSMAND_ROUTER_V2);
		g.getTracks().add(new Track());
		g.getTracks().get(0).getSegments().add(seg);
		return g.getAnalysis(0);
	}
}
