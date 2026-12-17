package net.osmand.wiki;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.sql.SQLException;
import java.util.HashMap;

import org.junit.Test;

public class WikiApostropheTemplateTest {

	@Test
	public void apostropheTemplateBeforeBold() throws IOException, SQLException {
		String text = "L{{'}}'''église Saint-Martin''' est un édifice catholique.";
		assertEquals("L'église Saint-Martin est un édifice catholique.", shortDescription("fr", text));
		String html = html("fr", text);
		assertTrue(html, html.contains("L&#39;<b>église Saint-Martin</b>"));
	}

	@Test
	public void apostropheTemplateBeforeItalic() throws IOException, SQLException {
		assertEquals("l'Aula magna et le", shortDescription("fr", "l{{'}}''Aula magna'' et le"));
	}

	private static String shortDescription(String lang, String text) throws IOException, SQLException {
		return WikiDatabasePreparation.getShortDescr(raw(lang, text), model(lang));
	}

	private static String html(String lang, String text) throws IOException, SQLException {
		return WikiDatabasePreparation.generateHtmlArticle(raw(lang, text), model(lang));
	}

	private static String raw(String lang, String text) throws IOException, SQLException {
		return WikiDatabasePreparation.removeMacroBlocks(new StringBuilder(text), null, new HashMap<>(), null, lang,
				"Test", null, null);
	}

	private static CustomWikiModel model(String lang) {
		return new CustomWikiModel("https://" + lang + ".wikipedia.org/wiki/${image}",
				"https://" + lang + ".wikipedia.org/wiki/${title}", null, true);
	}
}
