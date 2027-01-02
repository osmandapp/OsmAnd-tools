package net.osmand.obf.preparation;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

import java.util.List;
import java.util.Map;

import org.junit.Test;

public class ConditionalRestrictionsTest {

	@Test
	public void timeConditions() {
		check("no_left_turn @ (Mo-Fr 07:00-09:00,16:00-18:00)", "no_left_turn", "Mo-Fr 07:00-09:00,16:00-18:00");
		check("no_right_turn @ (Su,PH 07:00-14:00)", "no_right_turn", "Su,PH 07:00-14:00");
		check("only_right_turn @ (Mo-Fr 07:00-20:00; PH off)", "only_right_turn", "Mo-Fr 07:00-20:00; PH off");
		check("no_left_turn @ 2026 Jun 23-2026 Oct 30", "no_left_turn", "2026 Jun 23-2026 Oct 30");
		check("no_left_turn @ (Mo-Fr 07:00-09:00); no_u_turn @ (Sa)", "no_left_turn", "Mo-Fr 07:00-09:00", "no_u_turn", "Sa");
	}

	@Test
	public void otherConditionsAreSkipped() {
		check(null);
		check("yes");
		check("no_u_turn @ (\"If the u-turn permitted sign has been removed\")");
		check("no_left_turn @ (weight>3.5)");
		check("no_left_turn @ trucks");
		check("no_right_turn @ (Mo-Fr 08:00-20:00; Sa 08:00-14:00 AND maxlength >9)");
	}

	@Test
	public void except() {
		assertEquals("bicycle", ConditionalRestrictions.normalizeExcept("bicycle"));
		assertEquals("bicycle;psv", ConditionalRestrictions.normalizeExcept(" bicycle; PSV,bicycle;"));
		assertNull(ConditionalRestrictions.normalizeExcept(null));
		assertNull(ConditionalRestrictions.normalizeExcept(" ; "));
	}

	private void check(String value, String... expected) {
		List<Map.Entry<String, String>> res = ConditionalRestrictions.parse(value);
		assertEquals(value, expected.length / 2, res.size());
		for (int i = 0; i < res.size(); i++) {
			assertEquals(value, expected[2 * i], res.get(i).getKey());
			assertEquals(value, expected[2 * i + 1], res.get(i).getValue());
		}
	}
}
