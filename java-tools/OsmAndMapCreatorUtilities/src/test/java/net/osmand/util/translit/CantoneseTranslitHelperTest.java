package net.osmand.util.translit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

import org.junit.Test;

public class CantoneseTranslitHelperTest {

	@Test
	public void hanNamesAreSpelledAsOnSigns() {
		check("人和荳品廠", "Yan Wo Tau Pan Chong");
		check("旺角", "Mong Kok");
		check("尖沙咀", "Tsim Sha Tsui");
		check("深水埗", "Sham Shui Po");
		check("筲箕灣", "Shau Kei Wan");
		check("香港九龍", "Hong Kong Kowloon");
	}

	@Test
	public void otherCharactersStay() {
		check("PPC動物診所", "PPC Tung Mat Chan So");
		check("益田站A", "Yick Tin Tsam A");
		check("天后廟(北)", "Tin Hau Miu (Pak)");
		assertNull(CantoneseTranslitHelper.getEnglishTransliteration("Pacific Coffee"));
	}

	@Test
	public void latinPartOfTheNameIsUsed() {
		check("中華廣場 China Plaza", "China Plaza");
		check("大街(營地大街) Rua dos Mercadores", "Rua dos Mercadores");
		check("M148 東望洋斜巷 Calçada da Guia", "M148 Calçada da Guia");
		check("南澳花園(第一座) Bloco 1", "Nam O Fa Yuen (Tai Yat Cho) Bloco 1");
		check("A座 Block A", "Block A");
		check("新發街 San Fat Street (505)", "San Fat Street (505)");
	}

	private static void check(String name, String expected) {
		assertEquals(expected, CantoneseTranslitHelper.getEnglishTransliteration(name));
	}
}
