package net.osmand.server.api.turnlanes;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.Assert;
import org.junit.Assume;
import org.junit.Test;

import com.google.gson.Gson;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;

import net.osmand.server.api.turnlanes.TurnLanesRules.Change;
import net.osmand.server.api.turnlanes.TurnLanesRules.DiffType;
import net.osmand.server.api.turnlanes.TurnLanesRules.Title;

public class TurnLanesRulesTest {

	/**
	 * Trips of real maps with the rules true at every step, as the prototype the tree was chosen on gave them. They are
	 * not in the repository, without them it is skipped.
	 */
	@Test
	public void sameAsPrototype() throws IOException {
		InputStream trips = getClass().getResourceAsStream("/turnlanes/rules_v2.jsonl");
		Assume.assumeNotNull(trips);
		List<String> wrong = new ArrayList<>();
		int n = 0, trip = 0;
		try (BufferedReader in = new BufferedReader(new InputStreamReader(trips, StandardCharsets.UTF_8))) {
			for (String line; (line = in.readLine()) != null; trip++) {
				JsonObject t = new Gson().fromJson(line, JsonObject.class);
				List<JsonObject> contexts = new ArrayList<>();
				List<String> expected = new ArrayList<>();
				for (JsonElement e : t.getAsJsonArray("steps")) {
					contexts.add(e.getAsJsonObject().getAsJsonObject("context"));
					expected.add(e.getAsJsonObject().get("true").getAsString());
				}
				for (int i = 0; i < contexts.size(); i++, n++) {
					List<String> got = new ArrayList<>();
					TurnLanesRules.rules(contexts, i, t.get("left_side").getAsBoolean()).forEach((r, on) -> {
						if (on) {
							got.add(r);
						}
					});
					if (!String.join(" ", got).equals(expected.get(i))) {
						wrong.add("trip " + trip + " step " + i + ": " + got + ", expected " + expected.get(i));
					}
				}
			}
		}
		Assert.assertTrue("no steps read", n > 500);
		Assert.assertTrue(wrong.size() + " of " + n + " differ: " + wrong, wrong.isEmpty());
	}

	/** the leaves cover every type, change and rules and do not overlap */
	@Test
	public void oneClassForAny() {
		Set<String> seen = new HashSet<>();
		for (int bits = 0; bits < 1 << TurnLanesRules.RULES.size(); bits++) {
			Map<String, Boolean> rules = new LinkedHashMap<>();
			for (int i = 0; i < TurnLanesRules.RULES.size(); i++) {
				rules.put(TurnLanesRules.RULES.get(i).id(), (bits >> i & 1) == 1);
			}
			for (DiffType type : DiffType.values()) {
				List<Change> changes = type == DiffType.T3 ? Collections.singletonList(null) : Change.of(type);
				for (Change change : changes) {
					int n = 0;
					for (Title c : TurnLanesRules.CLASSES) {
						n += TurnLanesRules.holds(c.id(), type, change, rules) ? 1 : 0;
					}
					if (n != 1) {
						Assert.fail(n + " classes for " + type + " " + change + " " + rules);
					}
					seen.add(TurnLanesRules.classOf(type, change, rules));
				}
			}
		}
		Assert.assertEquals(TurnLanesRules.CLASSES.size(), seen.size());
	}

	/** answers of the labelled diffs of the first fixes */
	@Test
	public void changes() {
		Assert.assertEquals(Change.ADD, TurnLanesRules.change(null, null, "KL", "+C|C|TR"));
		Assert.assertEquals(Change.DROP, TurnLanesRules.change("C", "+C|+C|TR", null, null));
		Assert.assertEquals(Change.TURN, TurnLanesRules.change("C", "+C|C|TR", "KL", "+C|C|TR"));
		Assert.assertEquals(Change.MORE, TurnLanesRules.change("TL", "+TL|C|C", "TL", "+TL|+C|C"));
		Assert.assertEquals(Change.FEWER, TurnLanesRules.change("TL", "+TL,C|+C|C", "TL", "+TL,C|C|C"));
		Assert.assertEquals(Change.ORDER, TurnLanesRules.change("TL", "+TL,TU|C|C", "TL", "+TU,TL|C|C"));
		Assert.assertEquals(Change.LANES, TurnLanesRules.change("TL", "+TL|C|C", "TL", "+TL|C"));
		Assert.assertEquals(Change.LANES, TurnLanesRules.change("TL", "+TL|C|C", "TL", "TL|+C|C"));
		Assert.assertEquals(Change.LANES, TurnLanesRules.change("TL", "+TL|C|C", "TL", "+TL|C|TR"));
		Assert.assertEquals(Change.LANES, TurnLanesRules.change("TL", null, "TL", "+TL|C"));
		Assert.assertNull(TurnLanesRules.change("TL", "+TL|C", "TL", "+TL|C"));
	}

	@Test
	public void types() {
		Assert.assertNull(TurnLanesRules.diffType("TL", "+TL|C", false, "TL", "+TL|C", false));
		Assert.assertEquals(DiffType.T1, TurnLanesRules.diffType("TL", "+TL|C", false, null, null, false));
		Assert.assertEquals(DiffType.T1, TurnLanesRules.diffType("TL", "+TL|C", false, "KL", "+TL|C", true));
		Assert.assertEquals(DiffType.T2, TurnLanesRules.diffType("TL", "+TL|C", false, "TL", null, true));
		Assert.assertEquals(DiffType.T3, TurnLanesRules.diffType("C", "+C|C", false, "C", "+C|C", true));
	}
}
