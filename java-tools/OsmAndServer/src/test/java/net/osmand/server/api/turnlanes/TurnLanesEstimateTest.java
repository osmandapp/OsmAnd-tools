package net.osmand.server.api.turnlanes;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.IntPredicate;

import org.junit.Assert;
import org.junit.Test;

import net.osmand.server.api.turnlanes.TurnLanesEstimate.Result;
import net.osmand.server.api.turnlanes.TurnLanesEstimate.Zone;
import net.osmand.server.api.turnlanes.repo.TurnLanesAssessmentRepository.Diff;
import net.osmand.server.api.turnlanes.repo.TurnLanesAssessmentRepository.Verdict;

/** The share of RED told from a sample against the one of all the diffs, which is known here. */
public class TurnLanesEstimateTest {

	private static final String TURN = "T1 & !R1 & !R2", STRAIGHT = "T1 & R1 & !R5 & !R3";

	private static Diff diff(long id, String leaf, int weight, double dist) {
		Diff d = new Diff();
		d.id = d.stepId = id;
		d.leaf = leaf;
		d.type = "T1";
		d.weight = weight;
		d.dist = dist;
		return d;
	}

	private static void mark(List<Diff> diffs, IntPredicate red) {
		diffs.stream().filter(d -> d.prob != null)
				.forEach(d -> d.verdict = red.test((int) d.id) ? Verdict.RED : Verdict.GREEN);
	}

	/** one diff with a third of all the trips is RED: its trips are not to be lost among the light ones */
	@Test
	public void heavyDiffKeepsItsWeight() {
		for (int seed = 0; seed < 50; seed++) {
			List<Diff> diffs = new ArrayList<>(List.of(diff(0, TURN, 30, 40)));
			for (int i = 1; i <= 60; i++) {
				diffs.add(diff(i, TURN, 1, 40));
			}
			TurnLanesEstimate.draw(diffs, TurnLanesEstimate.SAMPLE, seed);
			mark(diffs, id -> id == 0);
			Result r = TurnLanesEstimate.of(diffs, 0);
			Assert.assertEquals(50, r.sampled());
			Assert.assertEquals(1 / 3d, r.red(), 0.001);
			Assert.assertEquals(Zone.FAIL, r.zone());
			Assert.assertTrue(r.low() <= 1 / 3d && r.high() >= 1 / 3d);
		}
	}

	/** weights, distances and classes of all kinds: right on the average, and the interval has the truth in it */
	@Test
	public void noBias() {
		double sum = 0;
		int n = 1000, covered = 0;
		double truth = 0;
		for (int seed = 0; seed < n; seed++) {
			List<Diff> diffs = new ArrayList<>();
			double red = 0;
			for (int i = 1; i <= 300; i++) {
				diffs.add(diff(i, i % 3 == 0 ? TURN : STRAIGHT, 1 + 60 / i, i % 5 * 10));
				red += i % 7 == 0 ? diffs.get(i - 1).weight : 0;
			}
			truth = red / diffs.stream().mapToInt(d -> d.weight).sum();
			TurnLanesEstimate.draw(diffs, TurnLanesEstimate.SAMPLE, seed);
			mark(diffs, id -> id % 7 == 0);
			Result r = TurnLanesEstimate.of(diffs, 0);
			sum += r.red();
			covered += r.low() <= truth && truth <= r.high() ? 1 : 0;
		}
		Assert.assertEquals(truth, sum / n, 0.01);
		Assert.assertTrue("covered " + covered, covered >= 0.9 * n);
	}

	/** a label says little of what it was not asked about, and all of them GREEN is not a certainty */
	@Test
	public void fewLabelsAreNoPass() {
		List<Diff> diffs = new ArrayList<>();
		for (int i = 1; i <= 200; i++) {
			diffs.add(diff(i, i <= 180 ? TURN : STRAIGHT, 1, 40));
		}
		TurnLanesEstimate.draw(diffs, TurnLanesEstimate.SAMPLE, 1);
		List<Diff> sample = diffs.stream().filter(d -> d.prob != null).toList();
		sample.stream().filter(d -> d.leaf.equals(TURN)).findFirst().orElseThrow().verdict = Verdict.GREEN;
		Result r = TurnLanesEstimate.of(diffs, 0);
		Assert.assertEquals(Zone.OPEN, r.zone());
		Assert.assertEquals(0, r.red(), 0);
		Assert.assertEquals(0, r.low(), 0);
		Assert.assertTrue("the other class may be all RED, " + r.high(), r.high() > 0.5);
		Assert.assertEquals(0.1, r.uncovered(), 1e-9);

		mark(diffs, id -> false);
		r = TurnLanesEstimate.of(diffs, 0);
		Assert.assertEquals(Zone.PASS, r.zone());
		Assert.assertTrue("" + r.high(), r.high() > 0.02 && r.high() < 0.1);
	}

	/** the share alone is not enough: 1 RED of 10 labels may be a third of them all */
	@Test
	public void intervalDecides() {
		Assert.assertEquals(Zone.PASS, TurnLanesEstimate.zone(0.1, new double[] {0.04, 0.19}, 0, 0));
		Assert.assertEquals(Zone.GREY, TurnLanesEstimate.zone(0.1, new double[] {0.02, 0.2}, 0, 0));
		Assert.assertEquals(Zone.FAIL, TurnLanesEstimate.zone(0.2, new double[] {0.11, 0.35}, 0, 0));
		Assert.assertEquals(Zone.GREY, TurnLanesEstimate.zone(0.2, new double[] {0.1, 0.35}, 0, 0));
		Assert.assertEquals(Zone.GREY, TurnLanesEstimate.zone(0.15, new double[] {0.14, 0.16}, 0, 0));

		List<Diff> diffs = new ArrayList<>();
		for (int i = 1; i <= 200; i++) {
			diffs.add(diff(i, TURN, 1, 40));
		}
		TurnLanesEstimate.draw(diffs, 10, 1);
		mark(diffs, id -> false);
		Result r = TurnLanesEstimate.of(diffs, 0);
		Assert.assertEquals("10 GREEN of 200", Zone.GREY, r.zone());
		Assert.assertTrue(r.explanation().toString(), r.explanation().get(1).startsWith("At most 10% RED, but"));
		TurnLanesEstimate.draw(diffs, 20, 1);
		mark(diffs, id -> false);
		Assert.assertEquals("30 GREEN of 200", Zone.PASS, TurnLanesEstimate.of(diffs, 0).zone());
	}

	/** no diff is of a trip B failed on, so the marks can not pass it; they can still fail it */
	@Test
	public void lostTripsAreNoPass() {
		List<Diff> diffs = new ArrayList<>(List.of(diff(1, TURN, 10, 40)));
		TurnLanesEstimate.draw(diffs, 1, 1);
		mark(diffs, id -> false);
		Assert.assertEquals(Zone.PASS, TurnLanesEstimate.of(diffs, 0).zone());
		Assert.assertEquals(Zone.LOST, TurnLanesEstimate.of(diffs, 15).zone());
		Assert.assertEquals("nothing to mark", Zone.LOST, TurnLanesEstimate.of(List.of(), 15).zone());
		Assert.assertEquals(Zone.NONE, TurnLanesEstimate.of(List.of(), 0).zone());
		Assert.assertEquals("there is what to mark first", Zone.NONE, TurnLanesEstimate.zone(null, null, 3, 15));
		mark(diffs, id -> true);
		Assert.assertEquals(Zone.FAIL, TurnLanesEstimate.of(diffs, 15).zone());
	}

	/** more diffs are added to the sample, none leaves it, and it is the one a larger sample would have been */
	@Test
	public void extendedSampleIsALargerOne() {
		List<Diff> diffs = new ArrayList<>(), atOnce = new ArrayList<>();
		for (int i = 1; i <= 200; i++) {
			diffs.add(diff(i, TURN, 1 + i % 9, i % 50));
			atOnce.add(diff(i, TURN, 1 + i % 9, i % 50));
		}
		TurnLanesEstimate.draw(diffs, 50, 7);
		Set<Long> first = new HashSet<>();
		diffs.stream().filter(d -> d.prob != null).forEach(d -> first.add(d.id));
		TurnLanesEstimate.draw(diffs, 20, 7);
		TurnLanesEstimate.draw(atOnce, 70, 7);
		for (int i = 0; i < diffs.size(); i++) {
			Assert.assertEquals(atOnce.get(i).prob, diffs.get(i).prob);
			Assert.assertTrue(diffs.get(i).prob != null || !first.contains(diffs.get(i).id));
		}
	}

	/** what was known before counts for itself only: it was not drawn, so it stands for no other diff */
	@Test
	public void knownBeforeStandsForItself() {
		List<Diff> diffs = new ArrayList<>(List.of(diff(1, TURN, 10, 40), diff(2, TURN, 30, 40), diff(3, TURN, 60, 40)));
		diffs.get(0).prob = 1d;
		diffs.get(0).verdict = Verdict.RED;
		Result r = TurnLanesEstimate.of(diffs, 0);
		Assert.assertEquals(0.9, r.uncovered(), 1e-9);
		TurnLanesEstimate.draw(diffs, 2, 1);
		mark(diffs.subList(1, 3), id -> false);
		r = TurnLanesEstimate.of(diffs, 0);
		Assert.assertEquals(0.1, r.red(), 1e-9);
		Assert.assertEquals("all of it is marked", 0.1, r.high(), 1e-3);
		Assert.assertEquals(Zone.PASS, r.zone());
	}
}
