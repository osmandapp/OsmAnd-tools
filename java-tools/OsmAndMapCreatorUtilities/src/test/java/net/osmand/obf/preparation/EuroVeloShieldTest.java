package net.osmand.obf.preparation;

import static org.junit.Assert.assertEquals;

import java.util.HashMap;
import java.util.Map;

import org.junit.Test;

public class EuroVeloShieldTest {

	private static final Map<String, String> SYMBOL_SHIELD = Map.of(
			"shield_bg", "osmc_blue_3_bg", "shield_fg", "osmc_yellow_circle", "shield_fg_2", "osmc_white_bar",
			"shield_text", "EV1", "shield_textcolor", "black", "shield_waycolor", "blue");

	@Test
	public void euroVeloShieldReplacesSymbolAndKeepsWayColor() {
		for (String ref : new String[] {"EV12", "EV 12", "EV-12"}) {
			assertEquals(Map.of("shield_bg", "osmc_blue_bg", "shield_fg", "osmc_eurovelo",
					"shield_text", "12", "shield_textcolor", "white", "shield_waycolor", "blue"), apply("bicycle", ref));
		}
	}

	@Test
	public void otherRoutesKeepTheirShield() {
		assertEquals(SYMBOL_SHIELD, apply("hiking", "EV1"));
		assertEquals(SYMBOL_SHIELD, apply("bicycle", null));
		assertEquals(SYMBOL_SHIELD, apply("bicycle", "R1"));
		assertEquals(SYMBOL_SHIELD, apply("bicycle", "EV7/BI1"));
		assertEquals(SYMBOL_SHIELD, apply("bicycle", "EV123"));
	}

	private static Map<String, String> apply(String route, String ref) {
		Map<String, String> relationTags = new HashMap<>(Map.of("route", route));
		if (ref != null) {
			relationTags.put("ref", ref);
		}
		Map<String, String> shieldTags = new HashMap<>(SYMBOL_SHIELD);
		IndexRouteRelationCreator.applyEuroVeloShieldTags(shieldTags, relationTags);
		return shieldTags;
	}
}
