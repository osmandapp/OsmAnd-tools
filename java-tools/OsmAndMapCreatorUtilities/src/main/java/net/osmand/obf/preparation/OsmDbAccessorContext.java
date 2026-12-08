package net.osmand.obf.preparation;

import java.sql.SQLException;
import java.util.List;
import java.util.Map;

import net.osmand.osm.edit.Entity;
import net.osmand.osm.edit.Node;
import net.osmand.osm.edit.Relation;
import net.osmand.osm.edit.Way;

public interface OsmDbAccessorContext {

	/**
	 * Load way with points (with tags) and tags
	 */
	public void loadEntityWay(Way e) throws SQLException;

	/**
	 * Load one level relation members :
	 * ways - loaded with tags and points, nodes with tags, relations with members and tags
	 */
	public void loadEntityRelation(Relation e) throws SQLException;

    public Map<Long, Node> retrieveAllRelationNodes(Relation e) throws SQLException;
    
    public long convertId(Entity e);

	/**
	 * Id of a way that is not in this extract (fetched from Overpass): the id an extract with this way gives it
	 * @param id OSM id
	 * @param nodes all nodes of the way with coordinates
	 */
	public long convertMissingWayId(long id, List<Node> nodes);
}
