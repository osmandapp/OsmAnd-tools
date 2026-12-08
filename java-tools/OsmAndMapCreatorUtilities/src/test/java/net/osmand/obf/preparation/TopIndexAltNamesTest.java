package net.osmand.obf.preparation;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.Test;

/** Alternative names of a top-index value (brand) from the name:xx of its POIs, as the OBF writer stores them */
public class TopIndexAltNamesTest {

	private static void addPois(TopIndexAltNames names, int pois, Map<String, String> poiNames) {
		for (int i = 0; i < pois; i++) {
			names.addPoi(poiNames);
		}
	}

	private static List<String> altNames(TopIndexAltNames names) {
		return List.copyOf(names.getAltNames());
	}

	@Test
	public void genericWordOfFewPoisIsDropped() {
		// Беларусбанк ATMs, nodes 1121996594 and 1121996765: name:ru=Банкомат, name:be=Банкамат
		TopIndexAltNames names = new TopIndexAltNames("Беларусбанк");
		addPois(names, 10, Map.of("ru", "Беларусбанк", "be", "Беларусбанк", "en", "Belarusbank"));
		addPois(names, 2, Map.of("ru", "Банкомат", "be", "Банкамат"));
		assertEquals(List.of("Belarusbank"), altNames(names));
	}

	@Test
	public void germanGenericWordOfFewPoisIsDropped() {
		// the same with a German ATM
		TopIndexAltNames names = new TopIndexAltNames("Sparkasse");
		addPois(names, 10, Map.of("de", "Sparkasse"));
		addPois(names, 2, Map.of("de", "Geldautomat"));
		assertEquals(List.of(), altNames(names));
	}

	@Test
	public void nameOfThreePoisIsKept() {
		TopIndexAltNames names = new TopIndexAltNames("Sparkasse");
		addPois(names, 20, Map.of("de", "Sparkasse"));
		addPois(names, 3, Map.of("de", "Geldautomat"));
		assertEquals(List.of("Geldautomat"), altNames(names));
	}

	@Test
	public void otherShopIsDropped() {
		// a PostNL point inside a Bruna shop carries the shop name
		TopIndexAltNames names = new TopIndexAltNames("PostNL");
		addPois(names, 10, Map.of("nl", "PostNL"));
		addPois(names, 1, Map.of("nl", "Bruna"));
		assertEquals(List.of(), altNames(names));
	}

	@Test
	public void namesOfOneLanguageEachAreKept() {
		// Berlin: Penny with name:fa on 14 POIs and name:ja on 1
		TopIndexAltNames names = new TopIndexAltNames("Penny");
		addPois(names, 20, Map.of());
		addPois(names, 14, Map.of("fa", "پنی"));
		addPois(names, 1, Map.of("ja", "ペニー"));
		assertEquals(Set.of("پنی", "ペニー"), names.getAltNames());
	}

	@Test
	public void nameOfLanguageMajorityIsKept() {
		// 2 of 5 POIs with a name:ru is not a minority
		TopIndexAltNames names = new TopIndexAltNames("Ozon");
		addPois(names, 3, Map.of("ru", "Ozon"));
		addPois(names, 2, Map.of("ru", "Озон"));
		assertEquals(List.of("Озон"), altNames(names));
	}

	@Test
	public void majorityInOneLanguageKeepsTheName() {
		// a minority of name:en (1 of 10), but 1 of 2 POIs with a name:fr
		TopIndexAltNames names = new TopIndexAltNames("Deutsche Bahn");
		addPois(names, 9, Map.of("en", "Deutsche Bahn"));
		addPois(names, 1, Map.of("en", "German Rail", "fr", "German Rail"));
		addPois(names, 1, Map.of("fr", "Deutsche Bahn"));
		assertEquals(List.of("German Rail"), altNames(names));
	}

	@Test
	public void partOfTheValueIsDropped() {
		// Почта is much shorter than Белпошта: not a spelling of it
		TopIndexAltNames names = new TopIndexAltNames("Белпошта");
		addPois(names, 9, Map.of("ru", "Белпочта", "en", "Belposhta"));
		addPois(names, 1, Map.of("ru", "Почта"));
		assertEquals(List.of("Belposhta", "Белпочта"), altNames(names));
	}

	@Test
	public void transliterationOfTheValueIsKept() {
		// Зара is a minority of name:ru, but it reads as Zara
		TopIndexAltNames names = new TopIndexAltNames("Zara");
		addPois(names, 8, Map.of("ru", "Zara"));
		addPois(names, 1, Map.of("ru", "Зара"));
		assertEquals(List.of("Зара"), altNames(names));
	}

	@Test
	public void spellingWithoutDiacriticsIsKept() {
		// Swedish Åhléns written without the diacritics in name:en
		TopIndexAltNames names = new TopIndexAltNames("Åhléns");
		addPois(names, 7, Map.of("en", "Åhléns"));
		addPois(names, 1, Map.of("en", "Ahlens"));
		assertEquals(List.of("Ahlens"), altNames(names));
	}

	@Test
	public void spellingOfTheMostUsedNameIsKept() {
		// Western Union in Arabic: a minority spelling close to the most used one
		TopIndexAltNames names = new TopIndexAltNames("Western Union");
		addPois(names, 8, Map.of("ar", "ويسترن يونيون"));
		addPois(names, 1, Map.of("ar", "ويسترن يونين"));
		assertEquals(Set.of("ويسترن يونيون", "ويسترن يونين"), names.getAltNames());
	}

	@Test
	public void singlePoiOfALanguageIsKept() {
		// Berlin: one Postbank has name:ar=مصرف ("bank"); nothing to compare with, so it stays (known limit)
		TopIndexAltNames names = new TopIndexAltNames("Postbank");
		addPois(names, 41, Map.of());
		addPois(names, 1, Map.of("ar", "مصرف"));
		assertEquals(List.of("مصرف"), altNames(names));
	}

	@Test
	public void nameWithAnotherNumberOfWordsIsSkipped() {
		// Amsterdam: name:en of a single store or of the full company name
		TopIndexAltNames names = new TopIndexAltNames("Hunkemöller");
		addPois(names, 1, Map.of("en", "Hunkemöller Flagship Store"));
		assertEquals(List.of(), altNames(names));
		names = new TopIndexAltNames("Enterprise");
		addPois(names, 1, Map.of("en", "Enterprise Rent-A-Car", "nl", "Enterprise"));
		assertEquals(List.of(), altNames(names));
		names = new TopIndexAltNames("Burger King");
		addPois(names, 1, Map.of("ru", "Бургер Кинг", "be", "Бургер"));
		assertEquals(List.of("Бургер Кинг"), altNames(names));
	}

	@Test
	public void valueAndCaseVariantsAreNotAltNames() {
		TopIndexAltNames names = new TopIndexAltNames("IKEA");
		addPois(names, 3, Map.of("de", "Ikea", "nl", "ikea", "sv", "IKEA"));
		assertEquals(List.of(), altNames(names));
	}

	@Test
	public void sameNameInSeveralLanguagesCountsOncePerPoi() {
		// Geldautomat in name:de, name:nl and name:en of one POI is 1 POI, not 3 (3 POIs would keep it)
		TopIndexAltNames names = new TopIndexAltNames("Sparkasse");
		addPois(names, 10, Map.of("de", "Sparkasse", "nl", "Sparkasse", "en", "Sparkasse"));
		addPois(names, 1, Map.of("de", "Geldautomat", "nl", "Geldautomat", "en", "Geldautomat"));
		assertEquals(List.of(), altNames(names));
	}

	@Test
	public void namesWithDotsGetVariantsWithoutDots() {
		TopIndexAltNames names = new TopIndexAltNames("Доктор Макс");
		addPois(names, 1, Map.of("en", "Dr. Max"));
		assertEquals(List.of("Dr  Max", "Dr Max", "Dr. Max"), altNames(names));
	}

	@Test
	public void valueWithDotsGetsVariantsWithoutDots() {
		TopIndexAltNames names = new TopIndexAltNames("Dr.Max");
		addPois(names, 1, Map.of("en", "Dr.Max"));
		assertEquals(List.of("Dr Max", "DrMax"), altNames(names));
	}

	@Test
	public void noNamesNoAltNames() {
		TopIndexAltNames names = new TopIndexAltNames("Rossmann");
		assertTrue(names.getAltNames().isEmpty());
		names.addPoi(Map.of());
		assertTrue(names.getAltNames().isEmpty());
	}

	@Test
	public void similarity() {
		assertEquals(1.0, TopIndexAltNames.similarity("zara", "zara"), 1e-9);
		assertEquals(0.0, TopIndexAltNames.similarity("", "zara"), 1e-9);
		// a much shorter name: Почта of Белпошта
		assertEquals(0.0, TopIndexAltNames.similarity(TopIndexAltNames.normalize("Почта"),
				TopIndexAltNames.normalize("Белпошта")), 1e-9);
		assertTrue(TopIndexAltNames.similarity(TopIndexAltNames.normalize("Зара"),
				TopIndexAltNames.normalize("Zara")) >= TopIndexAltNames.MIN_SIMILARITY);
		assertTrue(TopIndexAltNames.similarity(TopIndexAltNames.normalize("Geldautomat"),
				TopIndexAltNames.normalize("Sparkasse")) < TopIndexAltNames.MIN_SIMILARITY);
	}

	@Test
	public void normalize() {
		assertEquals("bielarusbank", TopIndexAltNames.normalize("«Беларусбанк»"));
		assertEquals("drmax", TopIndexAltNames.normalize("Dr. Max"));
		assertEquals("ahlens", TopIndexAltNames.normalize("Åhléns"));
	}
}
