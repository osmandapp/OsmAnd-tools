package net.osmand.obf.preparation;

import static org.junit.Assert.assertArrayEquals;

import org.junit.Test;

import net.osmand.osm.edit.Node;

public class SecondAddressNumbersTest {

	private final IndexAddressCreator creator = new IndexAddressCreator(null, new IndexCreatorSettings());

	private void check(String first, String second, String hname, String... tags) {
		Node node = new Node(48.1, 16.3, 1);
		for (int i = 0; i < tags.length; i += 2) {
			node.putTag(tags[i], tags[i + 1]);
		}
		assertArrayEquals(new String[] {first, second}, creator.splitSecondHouseNumber(node, hname, true));
	}

	@Test
	public void secondNumberGetsUnit() {
		check(null, "24-9/20", "1-9/20", "addr:housenumber", "1", "addr:unit", "9/20", "addr2:housenumber", "24");
	}

	@Test
	public void secondUnitIsPreferred() {
		check(null, "110-C South", "110-CS", "addr:housenumber", "110", "addr:unit", "CS",
				"addr2:housenumber", "110", "addr2:unit", "C South");
	}

	@Test
	public void secondNumberWithoutUnit() {
		check(null, "24", "1", "addr:housenumber", "1", "addr2:housenumber", "24");
	}

	@Test
	public void slashInUnitIsNotSecondNumber() {
		check(null, null, "1-9/20", "addr:housenumber", "1", "addr:unit", "9/20");
	}

	@Test
	public void slashInHouseNumber() {
		check("12", "5", "12/5", "addr:housenumber", "12/5");
		check("12-3", "5-3", "12/5-3", "addr:housenumber", "12/5", "addr:unit", "3");
		check("B-12", "5", "B-12/5", "addr:housenumber", "12/5", "addr:block_number", "B");
	}
}
