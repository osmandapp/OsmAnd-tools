package net.osmand.wiki;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.sql.SQLException;
import java.util.HashMap;

import org.junit.Test;

public class WikiShortDescriptionTest {

	@Test
	public void shortDescriptionStopsAtFirstSection() throws IOException, SQLException {
		String text = "'''Kostelna Street''' is a street in Kyiv.\n\n== History ==\nThe street was laid out in 1830.\n";
		assertEquals("Kostelna Street is a street in Kyiv.", shortDescription("en", text));
	}

	@Test
	public void shortDescriptionWithoutSourceMarkers() throws IOException, SQLException {
		String text = "The castle was the strongest fortress of the region."
				+ "<ref>{{cite web|url=https://example.org/castle|title=Castle}}</ref> It was built in the 14th century.\n";
		assertEquals("The castle was the strongest fortress of the region. It was built in the 14th century.",
				shortDescription("en", text));
	}

	@Test
	public void longSecondLeadParagraphNotTaken() throws IOException, SQLException {
		StringBuilder second = new StringBuilder();
		for (int i = 0; i < 40; i++) {
			second.append("The festival was overshadowed by student protests. ");
		}
		String text = "The 17th Berlinale took place from 23 June to 4 July 1967.\n\n" + second + "\n\n== Jury ==\nText.\n";
		assertEquals("The 17th Berlinale took place from 23 June to 4 July 1967.", shortDescription("en", text));
	}

	@Test
	public void leadWithoutTextFallsBackToFirstSection() throws IOException, SQLException {
		String text = "__NOTOC__\n[[File:Street.jpg|thumb|Street]]\n== History ==\nThe street was laid out in 1830.\n";
		String descr = shortDescription("en", text);
		assertTrue(descr, descr.contains("The street was laid out in 1830."));
		assertFalse(descr, descr.contains("div class"));
	}

	@Test
	public void leadOnlyOfSectionsStillUsed() throws IOException, SQLException {
		String text = "== History ==\nThe street was laid out in 1830.\n";
		assertTrue(shortDescription("en", text).contains("The street was laid out in 1830."));
	}

	@Test
	public void localizedCategoriesAreNotRendered() throws IOException, SQLException {
		String text = "Le musée est situé à Granville.\n\n[[Catégorie:Culture à Granville]]\n"
				+ "[[Catégorie:Musée d'histoire en France|C]]\n";
		CustomWikiModel model = model("fr");
		model.addCategoryAlias("Catégorie");
		String html = WikiDatabasePreparation.generateHtmlArticle(raw("fr", text), model);
		assertFalse(html, html.contains("Cat%C3%A9gorie") || html.contains("Catégorie"));
		assertTrue(html, html.contains("Le musée est situé à Granville."));
	}

	private static String shortDescription(String lang, String text) throws IOException, SQLException {
		return WikiDatabasePreparation.getShortDescr(raw(lang, text), model(lang));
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
