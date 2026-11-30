package net.osmand.obf.preparation;

import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import net.osmand.util.SearchAlgorithms;
import net.sf.junidecode.Junidecode;

/**
 * Alternative names of a top-index value (brand=Беларусбанк), written to the OBF after its wikidata id: the name:xx
 * of the POIs named by the value. A name of fewer than 3 POIs is dropped when it is a minority of its language and
 * unlike both the value and the most used name of that language: Банкомат on 2 of 521 POIs of Беларусбанк with a
 * name:ru, Почта on 1 of 174 of Белпошта.
 */
public class TopIndexAltNames {

	static final int MIN_POIS = 3;
	static final int MIN_LANG_POIS = 2;
	static final double MAX_MINORITY_SHARE = 0.3;
	static final double MIN_SIMILARITY = 0.4;
	// a much shorter name is a part of the other one (Почта of Белпошта)
	static final double MIN_LENGTH_SHARE = 0.75;
	// no collator ! (mix with .)
	private static final Comparator<String> NAME_COMPARATOR = Comparator.comparing(String::toLowerCase);

	private final String value;
	private final int valueParts;
	// alternative name -> POIs named by the value that carry it
	private final Map<String, Integer> altNamePois = new TreeMap<>(NAME_COMPARATOR);
	// language -> name:xx of the POIs named by the value, the value itself included -> POIs
	private final Map<String, Map<String, Integer>> langNames = new HashMap<>();

	public TopIndexAltNames(String value) {
		this.value = value;
		this.valueParts = SearchAlgorithms.split(value).size();
	}

	/**
	 * @param names language -> name:xx of one POI named by the value; names with another number of words are skipped
	 */
	public void addPoi(Map<String, String> names) {
		Set<String> poiAltNames = new TreeSet<>(NAME_COMPARATOR);
		for (Map.Entry<String, String> e : names.entrySet()) {
			String name = e.getValue();
			if (SearchAlgorithms.split(name).size() == valueParts) {
				langNames.computeIfAbsent(e.getKey(), k -> new TreeMap<>(NAME_COMPARATOR)).merge(name, 1, Integer::sum);
				if (!name.equalsIgnoreCase(value)) {
					poiAltNames.add(name);
				}
			}
		}
		for (String name : poiAltNames) {
			altNamePois.merge(name, 1, Integer::sum);
		}
	}

	public Set<String> getAltNames() {
		if (langNames.isEmpty()) {
			return Collections.emptySet();
		}
		Set<String> altNames = new TreeSet<>(NAME_COMPARATOR);
		// only the variants of the value without dots: Dr.Max -> Dr Max, DrMax
		addAltName(altNames, value);
		for (Map.Entry<String, Integer> e : altNamePois.entrySet()) {
			if (e.getValue() >= MIN_POIS || !isLanguageMinority(e.getKey())) {
				addAltName(altNames, e.getKey());
			}
		}
		return altNames;
	}

	private void addAltName(Set<String> altNames, String name) {
		if (!name.equalsIgnoreCase(value)) {
			altNames.add(name);
		}
		if (name.indexOf('.') != -1) {
			for (String n : new String[] { name.replace(".", " "), name.replace(".", "") }) {
				if (!n.equalsIgnoreCase(value)) {
					altNames.add(n);
				}
			}
		}
	}

	// a minority in every language that has it
	private boolean isLanguageMinority(String name) {
		for (Map<String, Integer> names : langNames.values()) {
			Integer cnt = names.get(name);
			if (cnt != null && !isMinority(name, cnt, names)) {
				return false;
			}
		}
		return true;
	}

	private boolean isMinority(String name, int cnt, Map<String, Integer> names) {
		int total = 0;
		String mostUsed = null;
		for (Map.Entry<String, Integer> e : names.entrySet()) {
			total += e.getValue();
			if (mostUsed == null || e.getValue() > names.get(mostUsed)) {
				mostUsed = e.getKey();
			}
		}
		if (total < MIN_LANG_POIS || cnt >= MAX_MINORITY_SHARE * total) {
			return false;
		}
		String n = normalize(name);
		return similarity(n, normalize(value)) < MIN_SIMILARITY && similarity(n, normalize(mostUsed)) < MIN_SIMILARITY;
	}

	static String normalize(String name) {
		return Junidecode.unidecode(name).toLowerCase().replaceAll("[^\\p{L}\\p{N}]", "");
	}

	/**
	 * Dice coefficient of the character bigrams of two normalized names, 0 when name is much shorter than other
	 */
	static double similarity(String name, String other) {
		if (name.isEmpty() || other.isEmpty() || name.length() < MIN_LENGTH_SHARE * other.length()) {
			return 0;
		}
		Set<String> a = bigrams(name), b = bigrams(other);
		int common = 0;
		for (String g : a) {
			if (b.contains(g)) {
				common++;
			}
		}
		return 2.0 * common / (a.size() + b.size());
	}

	private static Set<String> bigrams(String s) {
		Set<String> g = new HashSet<>();
		for (int i = 0; i + 2 <= s.length(); i++) {
			g.add(s.substring(i, i + 2));
		}
		if (s.length() == 1) {
			g.add(s);
		}
		return g;
	}
}
