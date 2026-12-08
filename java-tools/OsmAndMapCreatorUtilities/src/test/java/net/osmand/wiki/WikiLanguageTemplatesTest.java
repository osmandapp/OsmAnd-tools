package net.osmand.wiki;

import static org.junit.Assert.assertEquals;

import java.io.IOException;
import java.sql.SQLException;
import java.util.HashMap;

import org.junit.Test;

public class WikiLanguageTemplatesTest {

	@Test
	public void langxAndIpa() throws IOException, SQLException {
		assertEquals("Khreshchatyk (Хрещатик, [xreʃt͡ʃɐˈtɪk]) is the main street of Kyiv.",
				shortDescription("en", "'''Khreshchatyk''' ({{langx|uk|Хрещатик}}, {{IPA|uk|xreʃt͡ʃɐˈtɪk}}) is the main street of Kyiv."));
	}

	@Test
	public void langDashCodeWithoutCodePrefix() throws IOException, SQLException {
		assertEquals("Янтарная улица (Янтарна вулиця, Amber street) — улица в Киеве.",
				shortDescription("ru", "Янтарная улица ({{lang-uk|Янтарна вулиця}}, {{lang-en|Amber street}}) — улица в Киеве."));
	}

	@Test
	public void audioAndEmptySeparatorsDropped() throws IOException, SQLException {
		assertEquals("«Деми́евская» («Демі́ївська») — станция.",
				shortDescription("ru", "«Деми́евская» ({{lang-uk|«Демі́ївська»}}, {{IPA audio link|LL-Q8798 (ukr)-X-Деміївська.wav}}) — станция."));
		assertEquals("Kyiv (Київ) is the capital.",
				shortDescription("en", "'''Kyiv''' ({{IPAc-en|ˈ|k|iː|j|ɪ|v}}; {{langx|uk|Київ|translit=Kyiv}}) is the capital."));
	}

	@Test
	public void langWithLinkAndFrenchTemplates() throws IOException, SQLException {
		assertEquals("Pyrohoshcha (Церква Пирогощі) is a church.",
				shortDescription("en", "Pyrohoshcha ({{lang|uk|[[Пирогоща|Церква Пирогощі]]}}) is a church."));
		assertEquals("Les Panzerdivisions à Bernay ([bɛʁnɛ]).",
				shortDescription("fr", "Les {{langue|de|Panzerdivisions}} à Bernay ({{API|bɛʁnɛ}})."));
	}

	@Test
	public void callParenthesesKept() throws IOException, SQLException {
		String raw = WikiDatabasePreparation.removeMacroBlocks(new StringBuilder("Call printf() in C (see below)."),
				null, new HashMap<>(), null, "en", "Test", null, null);
		assertEquals("Call printf() in C (see below).", raw);
		String entity = WikiDatabasePreparation.removeMacroBlocks(new StringBuilder("Built (in 2020&nbsp;) and (A&#59;)."),
				null, new HashMap<>(), null, "en", "Test", null, null);
		assertEquals("Built (in 2020&nbsp;) and (A&#59;).", entity);
	}

	private static String shortDescription(String lang, String text) throws IOException, SQLException {
		String raw = WikiDatabasePreparation.removeMacroBlocks(new StringBuilder(text), null, new HashMap<>(), null,
				lang, "Test", null, null);
		return WikiDatabasePreparation.getShortDescr(raw, new CustomWikiModel(
				"https://" + lang + ".wikipedia.org/wiki/${image}", "https://" + lang + ".wikipedia.org/wiki/${title}",
				null, true));
	}
}
