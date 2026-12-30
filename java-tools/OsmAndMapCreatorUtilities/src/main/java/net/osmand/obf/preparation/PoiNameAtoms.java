package net.osmand.obf.preparation;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

import com.google.protobuf.CodedOutputStream;

import net.osmand.binary.NameIndexReader;
import net.osmand.binary.NameIndexTile;
import net.osmand.binary.OsmandOdb.OsmAndPoiNameIndex.OsmAndPoiNameIndexData;
import net.osmand.binary.OsmandOdb.OsmAndPoiNameIndexDataAtom;
import net.osmand.obf.preparation.IndexPoiCreator.PoiTileBox;

class PoiNameAtoms {

	private static final int[] ZOOMS = { 8, 10, NameIndexTile.ZOOM };
	private static final int MIN_ATOMS_TO_JUMP = 4;
	private static final int JUMP_BYTES = 6;

	private final int dictionarySize;
	private final List<Atom> atoms = new ArrayList<>();

	private static class Atom {
		final OsmAndPoiNameIndexDataAtom.Builder builder;
		final PoiTileBox box;
		final int word;
		final NameIndexTile tile;
		final int[] next = new int[ZOOMS.length];
		int start;

		Atom(OsmAndPoiNameIndexDataAtom.Builder builder, PoiTileBox box, int word) {
			this.builder = builder;
			this.box = box;
			this.word = word;
			this.tile = NameIndexTile.of(builder.getX(), builder.getY(), null);
		}
	}

	PoiNameAtoms(int dictionarySize) {
		this.dictionarySize = dictionarySize;
	}

	void add(OsmAndPoiNameIndexDataAtom.Builder atom, PoiTileBox box) {
		atoms.add(new Atom(atom, box, NameIndexReader.getAtomWord(atom.getSuffixesBitsetIndexList(), dictionarySize)));
	}

	void write(OsmAndPoiNameIndexData.Builder block) {
		atoms.sort(Comparator.comparingInt((Atom a) -> a.word).thenComparingLong(a -> a.tile.id()));
		for (int z = ZOOMS.length - 1; z >= 0; z--) {
			findNext(z);
		}
		int start = 0;
		for (Atom a : atoms) {
			for (int z = 0; z < ZOOMS.length; z++) {
				setShift(a, z, 0);
			}
			a.start = start;
			start += CodedOutputStream.computeMessageSize(OsmAndPoiNameIndexData.ATOMS_FIELD_NUMBER, a.builder.build());
		}
		for (Atom a : atoms) {
			for (int z = 0; z < ZOOMS.length; z++) {
				setShift(a, z, (a.next[z] < atoms.size() ? atoms.get(a.next[z]).start : start) - a.start);
			}
			block.addAtoms(a.builder);
		}
	}

	private void findNext(int z) {
		for (int from = 0, to; from < atoms.size(); from = to) {
			Atom first = atoms.get(from);
			to = from + 1;
			while (to < atoms.size() && atoms.get(to).word == first.word
					&& atoms.get(to).tile.parent(ZOOMS[z]).equals(first.tile.parent(ZOOMS[z]))) {
				to++;
			}
			boolean sameAsInner = false;
			for (int inner = z + 1; inner < ZOOMS.length; inner++) {
				sameAsInner |= first.next[inner] == to;
			}
			if (to - from >= MIN_ATOMS_TO_JUMP && !sameAsInner) {
				first.next[z] = to;
			}
		}
	}

	private void setShift(Atom a, int z, int shift) {
		if (a.next[z] == 0) {
			return;
		}
		int value = Integer.reverseBytes(shift);
		if (z == 0) {
			a.builder.setShiftToNextZ8Tile(value);
		} else if (z == 1) {
			a.builder.setShiftToNextZ10Tile(value);
		} else {
			a.builder.setShiftToNextZ12Tile(value);
		}
	}

	List<PoiTileBox> getBoxes() {
		List<PoiTileBox> boxes = new ArrayList<>();
		for (Atom a : atoms) {
			boxes.add(a.box);
		}
		return boxes;
	}

	int getJumpBytes(int ind) {
		int bytes = 0;
		for (int next : atoms.get(ind).next) {
			bytes += next > 0 ? JUMP_BYTES : 0;
		}
		return bytes;
	}
}
