package net.osmand.wiki;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.sql.SQLException;
import java.util.HashMap;

import org.junit.Test;

public class WikiTemplateLeftoversTest {

	@Test
	public void citationUrlWithoutClosingBraces() throws IOException, SQLException {
		String html = html("en", "The ministry is headed by the minister,"
				+ "<ref>{{Cite web |date=2014 |title=Site |url=http://mon.gov.ua/About/Minister.html}}</ref> first deputy.");
		assertFalse(html, html.contains("}}"));
		assertTrue(html, html.contains("href=\"http://mon.gov.ua/About/Minister.html\""));
	}

	@Test
	public void citationUrlInReadOnlineTemplate() throws IOException, SQLException {
		String html = html("fr", "Le campus est peu urbanisé"
				+ "<ref name=crdp>Dossier, {{lire en ligne|url=http://www.crdp.ac-caen.fr/Lieux.pdf}}.</ref>.");
		assertFalse(html, html.contains("}}"));
		assertTrue(html, html.contains("href=\"http://www.crdp.ac-caen.fr/Lieux.pdf\""));
	}

	@Test
	public void citationUrlAfterSpace() throws IOException, SQLException {
		String html = html("fr", "Texte<ref>{{Lien web |url= https://x.fr/A |titre=T}}</ref> suite.");
		assertTrue(html, html.contains("href=\"https://x.fr/A\""));
	}

	@Test
	public void citationUrlWithAmpersandIsNumbered() throws IOException, SQLException {
		String html = html("es", "En 2022, tenía 926 habitantes.<ref>{{Cita web |url=https://www.ine.es/nomen2/"
				+ "inicio_a.do?accion=busqueda&numPag=0 |título=Nomenclátor}}</ref> Fin.");
		assertTrue(html, html.contains("habitantes.<a class=\"external autonumber\" href=\"https://www.ine.es/nomen2/"
				+ "inicio_a.do?accion=busqueda&#38;numPag=0\" rel=\"nofollow\">[1]</a> Fin."));
		assertFalse(html, html.contains(">https://www.ine.es"));
	}

	@Test
	public void labelledLinkWithAmpersandKeepsLabel() throws IOException, SQLException {
		String html = html("en", "See [https://ned.ipac.caltech.edu/byname?objname=IC+310&hconst=73 NED entry].");
		assertTrue(html, html.contains("<a class=\"external text\" href=\"https://ned.ipac.caltech.edu/byname?"
				+ "objname=IC+310&#38;hconst=73\" rel=\"nofollow\">NED entry</a>"));
	}

	@Test
	public void formatnumOfNestedTemplateLeavesNoBraces() throws IOException, SQLException {
		String html = html("sv", "År 2020 hade Orival {{formatnum:{{Stat/Frankrike/Kommuner/WD|Befolkning}}}} invånare. "
				+ "Det finns {{formatnum:1700}} studenter.");
		assertFalse(html, html.contains("{{") || html.contains("Stat/Frankrike"));
		assertTrue(html, html.contains("1700 studenter"));
	}

	private static String html(String lang, String text) throws IOException, SQLException {
		String raw = WikiDatabasePreparation.removeMacroBlocks(new StringBuilder(text), null, new HashMap<>(), null,
				lang, "Test", null, null);
		return WikiDatabasePreparation.generateHtmlArticle(raw, new CustomWikiModel(
				"https://" + lang + ".wikipedia.org/wiki/${image}", "https://" + lang + ".wikipedia.org/wiki/${title}",
				null, true));
	}
}
