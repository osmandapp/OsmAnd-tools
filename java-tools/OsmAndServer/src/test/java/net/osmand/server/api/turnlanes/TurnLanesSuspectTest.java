package net.osmand.server.api.turnlanes;

import java.util.List;

import org.junit.Assert;
import org.junit.Test;

import net.osmand.server.api.turnlanes.repo.TurnLanesAssessmentRepository.Diff;

/** answers of the fixes of #23884, #26072 and #26394 at places people marked */
public class TurnLanesSuspectTest {

	private static List<String> suspect(String turnA, String lanesA, String turnB, String lanesB) {
		Diff d = new Diff();
		d.turnA = turnA;
		d.lanesA = lanesA;
		d.turnB = turnB;
		d.lanesB = lanesB;
		return TurnLanesSuspect.of(d);
	}

	@Test
	public void marksWhatBrokeInB() {
		Assert.assertEquals(List.of("NO_ACTIVE"), suspect("TR", null, "TR", "C|C|TR,C"));
		Assert.assertEquals(List.of("NO_ACTIVE"), suspect("TR", "C|+TR|C", "TR", "C|TR,C|C"));
		Assert.assertEquals(List.of("OTHER_ARROW"), suspect("C", "+TL|+C|+C|TR", "KL", "+TL|+C|C|TR"));
		Assert.assertEquals(List.of("OTHER_ARROW"), suspect("C", "TL|+C|TR", "C", "+TL|C|TR"));
	}

	@Test
	public void quietWhenAHadItOrNothingIsWrong() {
		Assert.assertEquals("B fixed it", List.of(), suspect("TR", "C|TR", "TR", "C|+TR"));
		Assert.assertEquals("both", List.of(), suspect("KL", "+C|+C|C", "KL", "+C|C|C"));
		Assert.assertEquals("gone", List.of(), suspect("TL", "+TL,C|C", null, null));
		Assert.assertEquals("slight", List.of(), suspect("TR", "C|+TR", "C", "C|+TSLR"));
		Assert.assertEquals("roundabout", List.of(), suspect("RNDB2", null, "RNDB2", "+C|C"));
	}
}
