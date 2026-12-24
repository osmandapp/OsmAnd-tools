package net.osmand.server.api.turnlanes;

import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.junit.Assert;
import org.junit.Test;

import net.osmand.server.api.turnlanes.TurnLanesCauses.Origin;
import net.osmand.server.api.turnlanes.repo.TurnLanesAssessmentRepository.Traced;

/** trips of steps 100 m apart; what a build says is the same after the stages that are not given */
public class TurnLanesCausesTest {

	private static final String LANES = "C:TL|+C|+C", FEWER = "C:TL|C|+C";

	static String trace(String... after) {
		StringBuilder s = new StringBuilder("{\"ok\":true,\"stages\":[");
		for (int i = 0; i < TurnLanesRunner.STAGES.length; i++) {
			s.append(i == 0 ? "" : ",").append("[\"").append(TurnLanesRunner.STAGES[i]).append("\",\"")
					.append(after[Math.min(i, after.length - 1)]).append("\"]");
		}
		return s.append("]}").toString();
	}

	private static Traced step(int num, double metres, String a, String b) {
		return new Traced(num, 1, num, 10, 20, String.format(Locale.ROOT, "%.6f, 0.000000", metres / 111195), a, b);
	}

	private static String origin(Map<Long, Origin> of, long step) {
		Origin o = of.get(step);
		return o == null ? null : "S" + (o.stage() + 1) + " of " + o.source().at().num() + " S" + (o.source().stage() + 1);
	}

	/** Roswell Road: a new instruction at the last node takes lanes off at the ones before it */
	@Test
	public void chain() {
		Map<Long, Origin> of = TurnLanesCauses.origins(List.of(
				step(1, 0, trace(LANES), trace(LANES, FEWER)),
				step(2, 100, trace(LANES), trace(LANES)), // the same: what is before it follows it, not the ones after it
				step(3, 200, trace(LANES), trace(LANES, FEWER)),
				step(4, 300, trace(LANES), trace(LANES, FEWER)),
				step(5, 400, null, trace("KL:+C|+C|C,TSLR", "KL:C|+C|C,TSLR"))));
		Assert.assertEquals("S1 of 5 S1", origin(of, 5));
		Assert.assertEquals("S2 of 5 S1", origin(of, 4));
		Assert.assertEquals("S2 of 5 S1", origin(of, 3));
		Assert.assertNull(origin(of, 2));
		Assert.assertEquals("the second stage itself is another one", "S2 of 1 S2", origin(of, 1));
		Assert.assertEquals("", of.get(4L).source().a());
		Assert.assertEquals("after the stage it begins at", "KL:+C|+C|C,TSLR", of.get(4L).source().b());
	}

	@Test
	public void ownSource() {
		Map<Long, Origin> of = TurnLanesCauses.origins(List.of(
				step(1, 0, trace(LANES), trace(FEWER)),
				step(2, 100, trace(LANES), trace(LANES, LANES, LANES, LANES, "")),
				step(3, 200, trace(LANES), trace(FEWER))));
		Assert.assertEquals("another one before it is fitted to the next", "S1 of 1 S1", origin(of, 1));
		Assert.assertEquals("a later stage", "S5 of 2 S5", origin(of, 2));
	}

	@Test
	public void nothingToFitTo() {
		Map<Long, Origin> far = TurnLanesCauses.origins(List.of(
				step(1, 0, trace(LANES), trace(LANES, FEWER)), step(2, 500, trace(LANES), trace(FEWER))));
		Assert.assertEquals("no build looks as far", "S2 of 1 S2", origin(far, 1));
		Map<Long, Origin> turn = TurnLanesCauses.origins(List.of(
				step(1, 0, trace(LANES), trace(LANES, FEWER)), step(2, 100, trace("TR"), trace("TR")),
				step(3, 200, trace(LANES), trace(FEWER))));
		Assert.assertEquals("a turn without lanes is between them", "S2 of 1 S2", origin(turn, 1));
		Map<Long, Origin> slight = TurnLanesCauses.origins(List.of(
				step(1, 0, trace(LANES), trace(LANES, FEWER)), step(2, 100, trace("[MUTE] KL"), trace("[MUTE] KL")),
				step(3, 200, trace(LANES), trace(FEWER))));
		Assert.assertEquals("a slight one is passed over", "S2 of 3 S1", origin(slight, 1));
	}
}
