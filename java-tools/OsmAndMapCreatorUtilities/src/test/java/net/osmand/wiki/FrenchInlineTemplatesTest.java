package net.osmand.wiki;

import static org.junit.Assert.assertEquals;

import java.io.IOException;
import java.sql.SQLException;
import java.util.HashMap;

import org.junit.Test;

public class FrenchInlineTemplatesTest {

	@Test
	public void datesAndCenturies() throws IOException, SQLException {
		assertEquals("Christian Dior naît à Granville en janvier 1905.",
				shortDescription("fr", "Christian Dior naît à Granville en {{date-|janvier 1905}}."));
		assertEquals("Depuis le 1er janvier 2019, elle est une commune déléguée.",
				shortDescription("fr", "Depuis le {{Date|1|janvier|2019}}, elle est une commune déléguée."));
		assertEquals("Inaugurée le 30 octobre 1859, fermée le 1er janvier 1909.",
				shortDescription("fr", "Inaugurée le {{date|30|10|1859}}, fermée le {{Date|1 janvier 1909|dans les chemins de fer}}."));
		assertEquals("Un édifice de la fin du XIIIe siècle, remanié aux XVe-XVIe siècles.",
				shortDescription("fr", "Un édifice de la fin du {{s-|XIII}}, remanié aux {{sp-|XV|-|XVI|s}}."));
	}

	@Test
	public void shortWordsAndWrappers() throws IOException, SQLException {
		assertEquals("La 2e armée à 4 h 15, 21 communes, 15.5 °C, etc.",
				shortDescription("fr", "La {{2e|armée}} à {{heure|4|15}}, {{nobr|21 communes}}, {{tmp|15.5| °C}}{{etc.}}"));
		assertEquals("Le ruisseau le Batteret se jette dans la Sienne.",
				shortDescription("fr", "Le ruisseau {{Sandre|I7125000|texte=le Batteret}} se jette dans la {{sandre|I7--0200|texte=Sienne}}."));
	}

	@Test
	public void nestedTemplates() throws IOException, SQLException {
		assertEquals("La gare au début du XXe siècle.",
				shortDescription("fr", "La gare au début du {{nobr|{{XXe}} siècle}}."));
		assertEquals("« la 10e Panzer SS de regagner le contrôle »",
				shortDescription("fr", "{{citation|la {{10e}} {{langue|de|Panzer SS}} de regagner le contrôle}}"));
	}

	@Test
	public void reviewCases() throws IOException, SQLException {
		assertEquals("Le musée Christian-Dior est un musée situé à Granville.",
				shortDescription("fr", "Le {{terme défini|musée Christian-Dior}} est un musée situé à Granville."));
		assertEquals("Le milieu (topographie, occupation des sols, etc.) et",
				shortDescription("fr", "Le milieu (topographie, occupation des sols{{etc.}}) et"));
		assertEquals("Selon le ministère.", shortDescription("fr", "Selon le ministère{{,}}{{efn|note}}."));
		assertEquals("À l'issue du 1er tour, la 1re armée.", shortDescription("fr", "À l'issue du {{1er|tour}}, la {{1re|armée}}."));
		assertEquals("Le 1er janvier, en mai 1594, au XVIe ou XVIIe siècle.",
				shortDescription("fr", "Le {{date|1|janvier}}, en {{date||mai|1594}}, au {{sp-|XVI|ou|XVII}}."));
		assertEquals("Par Henri II Plantagenêt.", shortDescription("fr", "Par {{noble|Henri II (roi d'Angleterre)|Plantagenêt}}."));
		assertEquals("Superficie 1234 km², pluie 1.5 mm/a, peuplée de .",
				shortDescription("fr", "Superficie {{unité|1234|km|2}}, pluie {{unité|1.5|mm/a}}, peuplée de {{Unité|{{Population de France/dernière_pop}}|habitants}}."));
	}

	@Test
	public void onlyFrench() throws IOException, SQLException {
		assertEquals("Built in the .", shortDescription("en", "Built in the {{s-|XIII}}."));
	}

	private static String shortDescription(String lang, String text) throws IOException, SQLException {
		String raw = WikiDatabasePreparation.removeMacroBlocks(new StringBuilder(text), null, new HashMap<>(), null,
				lang, "Test", null, null);
		return WikiDatabasePreparation.getShortDescr(raw, new CustomWikiModel(
				"https://" + lang + ".wikipedia.org/wiki/${image}", "https://" + lang + ".wikipedia.org/wiki/${title}",
				null, true));
	}
}
