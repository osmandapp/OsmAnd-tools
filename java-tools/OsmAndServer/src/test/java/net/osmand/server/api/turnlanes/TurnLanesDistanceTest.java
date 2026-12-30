package net.osmand.server.api.turnlanes;

import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVRecord;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Test;

public class TurnLanesDistanceTest {

	/** against pairs scored by the reference implementation; they are not in the repository, without them it is skipped */
	@Test
	public void sameAsReference() throws IOException {
		InputStream pairs = getClass().getResourceAsStream("/turnlanes/driver_oracle.csv");
		Assume.assumeNotNull(pairs);
		List<String> wrong = new ArrayList<>();
		int n = 0;
		try (Reader r = new InputStreamReader(pairs, StandardCharsets.UTF_8)) {
			for (CSVRecord rec : CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).build().parse(r)) {
				double expected = Double.parseDouble(rec.get("driver"));
				double got = TurnLanesDistance.driver(rec.get("s1"), rec.get("s2"));
				n++;
				if (got != expected) {
					wrong.add("'" + rec.get("s1") + "' vs '" + rec.get("s2") + "': " + got + ", reference " + expected);
				}
			}
		}
		Assert.assertTrue("no pairs read", n > 1000);
		Assert.assertTrue(wrong.size() + " of " + n + " differ, first: " + wrong.subList(0, Math.min(10, wrong.size())),
				wrong.isEmpty());
	}

	@Test
	public void levels() {
		Assert.assertEquals(0, TurnLanesDistance.driver("TL:+TL|C", "TL:+TL|C"), 0);
		// KL against TL is nothing to a driver, C against TL is a major difference
		Assert.assertEquals(TurnLanesDistance.Level.NEGLIGIBLE,
				TurnLanesDistance.level(TurnLanesDistance.driver("KL", "TL")));
		Assert.assertEquals(TurnLanesDistance.Level.MAJOR,
				TurnLanesDistance.level(TurnLanesDistance.driver("C", "TL")));
		Assert.assertEquals(TurnLanesDistance.driver("TL:+TL|C", "C:TL|+C"),
				TurnLanesDistance.driver("C:TL|+C", "TL:+TL|C"), 0);
	}
}
