package net.osmand.server.api.turnlanes;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;

import net.osmand.server.api.turnlanes.TurnLanesCollisions.Code;
import net.osmand.server.api.turnlanes.TurnLanesCollisions.Exit;
import net.osmand.server.api.turnlanes.TurnLanesCollisions.Place;

/**
 * The golden cases of dataset 2 "Cases_v2 regions 20K": the confirmed answers of cases_v2.csv and the diffs of runs
 * 9 -> 10 with a verdict, at the steps of real maps. Made by test/turn-lanes-solver/fixture.py, which also gives the
 * answers of the prototype.
 */
public class TurnLanesCollisionsTest {

	private static final List<JsonObject> CASES = new ArrayList<>();

	/** the confirmed answers the model finds wrong, by step: where it loses the real target of a lane */
	private static final Map<Long, String> MISSED = Map.of(
			1863343L, "LEAD only: the corridor ends after the marking changes, the route bears right just past it",
			1863710L, "the left lane goes on in the next turn:lanes, its left turn is past the corridor",
			1866159L, "Z is both straight on and the bend 15 m on: the left lane is for the bend, the through ones "
					+ "have no road of their own");

	@BeforeClass
	public static void read() throws IOException {
		InputStream in = TurnLanesCollisionsTest.class.getResourceAsStream("/turnlanes/collisions_v2.jsonl");
		try (BufferedReader r = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
			for (String line; (line = r.readLine()) != null; ) {
				CASES.add(new Gson().fromJson(line, JsonObject.class));
			}
		}
	}

	private static Place place(JsonObject c) {
		List<JsonObject> steps = new ArrayList<>();
		c.getAsJsonArray("steps").forEach(e -> steps.add(e.getAsJsonObject()));
		return TurnLanesCollisions.place(steps, 0, c.get("left_side").getAsBoolean());
	}

	/** "[MUTE] KL:+C|+C" -> "+C|+C", null without lanes */
	private static String lanes(String instruction) {
		int colon = instruction.indexOf(':');
		return colon < 0 ? null : instruction.substring(colon + 1);
	}

	/** {strict, weak} as the prototype writes them, null when it abstains */
	private static JsonObject java(String answer, Place p) {
		List<int[]> strict = TurnLanesCollisions.check(answer, p, false), weak = TurnLanesCollisions.check(answer, p, true);
		if (strict == null) {
			return null;
		}
		JsonObject o = new JsonObject();
		o.add("strict", json(strict));
		o.add("weak", json(weak));
		return o;
	}

	private static JsonArray json(List<int[]> found) {
		TreeMap<String, JsonArray> sorted = new TreeMap<>();
		for (int[] v : found) {
			JsonArray a = new JsonArray();
			a.add(Code.values()[v[0]].name());
			a.add(v[1]);
			sorted.put(a.toString(), a);
		}
		JsonArray out = new JsonArray();
		sorted.values().forEach(out::add);
		return out;
	}

	private static JsonElement nullable(JsonObject c, String key) {
		return c.get(key).isJsonNull() ? null : c.get(key);
	}

	@Test
	public void sameAsPrototype() {
		List<String> wrong = new ArrayList<>();
		int n = 0;
		for (JsonObject c : CASES) {
			Place p = place(c);
			if (p == null) {
				Assert.assertFalse(c.toString(), c.get("unsat").getAsBoolean());
				continue;
			}
			boolean unsat = TurnLanesCollisions.feasible(TurnLanesCollisions.arrows(p.lanes), p.exits,
					TurnLanesCollisions.GEO_DEG) == null;
			if (unsat != c.get("unsat").getAsBoolean()) {
				wrong.add("step " + c.get("step") + ": unsat " + unsat);
			}
			List<String[]> answers = c.has("answer")
					? List.<String[]>of(new String[] {lanes(c.get("answer").getAsString()), "proto"})
					: List.of(new String[] {str(c, "a"), "proto_a"}, new String[] {str(c, "b"), "proto_b"});
			for (String[] a : answers) {
				JsonObject got = a[0] == null ? null : java(a[0], p);
				JsonElement expected = nullable(c, a[1]);
				if (!String.valueOf(got).equals(String.valueOf(expected))) {
					wrong.add("step " + c.get("step") + " " + a[0] + ": " + got + ", expected " + expected);
				}
				n++;
			}
		}
		Assert.assertTrue("no answers read", n > 300);
		Assert.assertTrue(wrong.size() + " of " + n + " differ: " + wrong, wrong.isEmpty());
	}

	private static String str(JsonObject c, String key) {
		return c.get(key).isJsonNull() ? null : c.get(key).getAsString();
	}

	@Test
	public void confirmedAnswers() {
		Map<Long, String> wrong = new TreeMap<>();
		int checked = 0;
		for (JsonObject c : CASES) {
			Place p = place(c);
			String answer = c.has("answer") ? lanes(c.get("answer").getAsString()) : null;
			List<int[]> found = p == null || answer == null ? null : TurnLanesCollisions.check(answer, p, false);
			if (found != null) {
				checked++;
				if (!found.isEmpty()) {
					wrong.put(c.get("step").getAsLong(), c.get("answer").getAsString() + " " + json(found));
				}
			}
		}
		Assert.assertTrue(checked > 150);
		Assert.assertEquals(wrong.toString(), MISSED.keySet(), wrong.keySet());
	}

	/** of the diffs with a verdict: none is GREEN and proved wrong in B only, none RED and proved wrong in A only */
	@Test
	public void verdicts() {
		List<String> wrong = new ArrayList<>();
		int decided = 0;
		for (JsonObject c : CASES) {
			Place p = place(c);
			if (p == null || !c.has("verdict")) {
				continue;
			}
			boolean a = proved(str(c, "a"), p), b = proved(str(c, "b"), p);
			String verdict = c.get("verdict").getAsString();
			decided += a != b ? 1 : 0;
			if (verdict.equals("GREEN") && b && !a || verdict.equals("RED") && a && !b) {
				wrong.add("step " + c.get("step") + " " + verdict + ": " + str(c, "a") + " -> " + str(c, "b"));
			}
		}
		Assert.assertTrue(wrong.toString(), wrong.isEmpty());
		Assert.assertTrue(decided > 3);
	}

	/** a collision of the PROOF level */
	private static boolean proved(String answer, Place p) {
		List<int[]> strict = answer == null ? null : TurnLanesCollisions.check(answer, p, false);
		List<int[]> weak = answer == null ? null : TurnLanesCollisions.check(answer, p, true);
		return strict != null && strict.stream().anyMatch(v -> weak.stream().anyMatch(w -> Arrays.equals(v, w)));
	}

	/** the search against all the ways to give the arrows, at every place the search is small enough for */
	@Test
	public void searchIsExact() {
		int n = 0;
		for (JsonObject c : CASES) {
			Place p = place(c);
			if (p == null) {
				continue;
			}
			int[][] arrows = TurnLanesCollisions.arrows(p.lanes);
			if (Math.pow(p.exits.size(), arrows.length) > 2e6) {
				continue;
			}
			for (double geo : new double[] {0, TurnLanesCollisions.GEO_DEG}) {
				Assert.assertEquals("step " + c.get("step"), brute(arrows, p.exits, geo),
						TurnLanesCollisions.feasible(arrows, p.exits, geo));
				n++;
			}
		}
		Assert.assertTrue(n > 500);
	}

	private static List<Set<Integer>> brute(int[][] arrows, List<Exit> exits, double geo) {
		List<Set<Integer>> poss = new ArrayList<>();
		for (int k = 0; k < arrows.length; k++) {
			poss.add(new HashSet<>());
		}
		boolean any = false;
		int[] m = new int[arrows.length];
		for (long code = 0, all = (long) Math.pow(exits.size(), arrows.length); code < all; code++) {
			long x = code;
			for (int k = 0; k < arrows.length; k++, x /= exits.size()) {
				m[k] = (int) (x % exits.size());
			}
			if (fits(arrows, exits, geo, m)) {
				any = true;
				for (int k = 0; k < arrows.length; k++) {
					poss.get(k).add(m[k]);
				}
			}
		}
		return any ? poss : null;
	}

	private static boolean fits(int[][] arrows, List<Exit> exits, double geo, int[] m) {
		for (int k = 0; k < arrows.length; k++) {
			if (!TurnLanesCollisions.allowed(arrows[k][1], exits.get(m[k]), geo) || k > 0 && m[k] < m[k - 1]) {
				return false;
			}
			for (int j = 0; j < k; j++) {
				boolean other = arrows[k][1] >= 0 && arrows[j][1] >= 0 && arrows[k][1] != arrows[j][1];
				if (m[k] == m[j] && !exits.get(m[k]).open() && (other || arrows[k][0] == arrows[j][0])) {
					return false;
				}
			}
		}
		return true;
	}
}
