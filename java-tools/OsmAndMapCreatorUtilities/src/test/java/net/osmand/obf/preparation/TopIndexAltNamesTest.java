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
		// Беларусбанк ATMs: node 1121996594 and 1121996765 carry name:ru=Банкомат, name:be=Банкамат
		TopIndexAltNames names = new TopIndexAltNames("Беларусбанк");
		addPois(names, 10, Map.of("ru", "Беларусбанк", "be", "Беларусбанк", "en", "Belarusbank"));
		addPois(names, 2, Map.of("ru", "Банкомат", "be", "Банкамат"));
		assertEquals(List.of("Belarusbank"), altNames(names));
	}

	@Test
	public void nameOfThreePoisIsKept() {
		TopIndexAltNames names = new TopIndexAltNames("Беларусбанк");
		addPois(names, 20, Map.of("ru", "Беларусбанк"));
		addPois(names, 3, Map.of("ru", "Банкомат"));
		assertEquals(List.of("Банкомат"), altNames(names));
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
	public void partOfTheValueIsDropped() {
		// Почта is much shorter than Белпошта: not a spelling of it
		TopIndexAltNames names = new TopIndexAltNames("Белпошта");
		addPois(names, 9, Map.of("ru", "Белпочта", "en", "Belposhta"));
		addPois(names, 1, Map.of("ru", "Почта"));
		assertEquals(List.of("Belposhta", "Белпочта"), altNames(names));
	}

	@Test
	public void otherBrandIsDropped() {
		// a Wildberries pick-up point inside a bank
		TopIndexAltNames names = new TopIndexAltNames("Wildberries");
		addPois(names, 10, Map.of("ru", "Вайлдберриз"));
		addPois(names, 1, Map.of("ru", "Белагропромбанк"));
		assertEquals(List.of("Вайлдберриз"), altNames(names));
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
	public void spellingOfTheMostUsedNameIsKept() {
		// Western Union in Arabic: a minority spelling close to the most used one
		TopIndexAltNames names = new TopIndexAltNames("Western Union");
		addPois(names, 8, Map.of("ar", "ويسترن يونيون"));
		addPois(names, 1, Map.of("ar", "ويسترن يونين"));
		assertEquals(Set.of("ويسترن يونيون", "ويسترن يونين"), names.getAltNames());
	}

	@Test
	public void singlePoiOfALanguageIsKept() {
		// nothing to compare with: one POI with a name:ko
		TopIndexAltNames names = new TopIndexAltNames("KUMON");
		addPois(names, 5, Map.of("en", "KUMON"));
		addPois(names, 1, Map.of("ko", "세븐일레븐"));
		assertEquals(List.of("세븐일레븐"), altNames(names));
	}

	@Test
	public void nameWithAnotherNumberOfWordsIsSkipped() {
		TopIndexAltNames names = new TopIndexAltNames("Burger King");
		addPois(names, 1, Map.of("ru", "Бургер Кинг", "be", "Бургер"));
		assertEquals(List.of("Бургер Кинг"), altNames(names));
	}

	@Test
	public void valueAndCaseVariantsAreNotAltNames() {
		TopIndexAltNames names = new TopIndexAltNames("Беларусбанк");
		addPois(names, 3, Map.of("ru", "БЕЛАРУСБАНК", "be", "беларусбанк"));
		assertEquals(List.of(), altNames(names));
	}

	@Test
	public void sameNameInSeveralLanguagesCountsOncePerPoi() {
		// Банкомат in name:ru, name:uk and name:be of one POI is 1 POI, not 3 (3 POIs would keep it)
		TopIndexAltNames names = new TopIndexAltNames("Беларусбанк");
		addPois(names, 10, Map.of("ru", "Беларусбанк", "uk", "Беларусбанк", "be", "Беларусбанк"));
		addPois(names, 1, Map.of("ru", "Банкомат", "uk", "Банкомат", "be", "Банкомат"));
		assertEquals(List.of(), altNames(names));
	}

	@Test
	public void namesWithDotsGetVariantsWithoutDots() {
		TopIndexAltNames names = new TopIndexAltNames("Доктор Макс");
		addPois(names, 1, Map.of("en", "Dr. Max"));
		assertEquals(List.of("Dr  Max", "Dr Max", "Dr. Max"), altNames(names));
	}

	@Test
	public void noNamesNoAltNames() {
		TopIndexAltNames names = new TopIndexAltNames("Беларусбанк");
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
		assertTrue(TopIndexAltNames.similarity(TopIndexAltNames.normalize("Банкомат"),
				TopIndexAltNames.normalize("Беларусбанк")) < TopIndexAltNames.MIN_SIMILARITY);
	}

	@Test
	public void normalize() {
		assertEquals("bielarusbank", TopIndexAltNames.normalize("«Беларусбанк»"));
		assertEquals("drmax", TopIndexAltNames.normalize("Dr. Max"));
	}
}
