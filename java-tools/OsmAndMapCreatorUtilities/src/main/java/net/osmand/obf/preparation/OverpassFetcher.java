package net.osmand.obf.preparation;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.zip.GZIPInputStream;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.json.JSONArray;
import org.json.JSONObject;

import net.osmand.binary.ObfConstants;
import net.osmand.osm.edit.Entity;
import net.osmand.osm.edit.Entity.EntityId;
import net.osmand.osm.edit.Entity.EntityType;
import net.osmand.osm.edit.Node;
import net.osmand.osm.edit.Relation;
import net.osmand.osm.edit.Relation.RelationMember;
import net.osmand.osm.edit.Way;

public class OverpassFetcher {

	private static final Log log = LogFactory.getLog(OverpassFetcher.class);
	private static OverpassFetcher instance;
	private static final int PREFETCH_BATCH = 2000;
	private static final int PREFETCH_THREADS = 2;
	private final String overpassUrl;
	// way elements of Overpass answers by OSM id, see prefetchWays()
	private final Map<Long, JSONObject> prefetchedWays = new HashMap<>();
	private final Set<Long> prefetchedIds = new HashSet<>();
	private String prefetchedDate;

	private OverpassFetcher() {
		this.overpassUrl = System.getenv("OVERPASS_URL");
		if (this.overpassUrl == null || this.overpassUrl.isEmpty()) {
			log.warn("OVERPASS_URL environment variable is not set.");
		} else {
			log.warn("OVERPASS_URL is configured.");
		}
	}

	public static synchronized OverpassFetcher getInstance() {
		if (instance == null) {
			instance = new OverpassFetcher();
		}
		return instance;
	}

	public boolean isOverpassConfigured() {
		return overpassUrl != null && !overpassUrl.isEmpty();
	}
	private JSONArray executeOverpassQuery(String query) {
		if (!isOverpassConfigured()) {
			return null;
		}
		String urlString = overpassUrl + "/api/interpreter";
		try {
			URL url = new URL(urlString);
			HttpURLConnection connection = (HttpURLConnection) url.openConnection();
			connection.setRequestMethod("POST");
			connection.setRequestProperty("Content-Type", "application/x-www-form-urlencoded");
			connection.setDoOutput(true);

			String body = "data=" + URLEncoder.encode(query, StandardCharsets.UTF_8.toString());
			try (OutputStream os = connection.getOutputStream()) {
				byte[] input = body.getBytes(StandardCharsets.UTF_8);
				os.write(input, 0, input.length);
			}

			int responseCode = connection.getResponseCode();
			if (responseCode == HttpURLConnection.HTTP_OK) {
				BufferedReader in = new BufferedReader(
						new InputStreamReader(new GZIPInputStream(connection.getInputStream())));
				String inputLine;
				StringBuilder response = new StringBuilder();
				while ((inputLine = in.readLine()) != null) {
					response.append(inputLine);
				}
				in.close();

				JSONObject jsonResponse = new JSONObject(response.toString());
				return jsonResponse.optJSONArray("elements");
			} else {
				log.error("Failed to fetch data from Overpass API. Response code: " + responseCode);
			}
		} catch (Exception e) {
			log.error("Error fetching data from Overpass API", e);
		}
		return null;
	}

	private String buildDateHeader(Long lastModifiedDate) {
		if (lastModifiedDate != null && lastModifiedDate > 0) {
			Instant instant = Instant.ofEpochMilli(lastModifiedDate);
			return "[date:\"" + DateTimeFormatter.ISO_INSTANT.format(instant) + "\"]";
		}
		return "";
	}

	private Map<EntityId, Entity> parseEntities(JSONArray elements, OsmDbAccessorContext ctx) {
		return parseEntities(elements, ctx, null, false);
	}

	/**
	 * @param internalIdByOsmId maps the id Overpass answers with back to the id the relation refers
	 *                          to, so initializeLinks() can match what was fetched. Null when the
	 *                          caller already works in plain OSM ids.
	 * @param withTags copy the tags of fetched ways
	 */
	private Map<EntityId, Entity> parseEntities(JSONArray elements, OsmDbAccessorContext ctx,
			Map<Long, Long> internalIdByOsmId, boolean withTags) {
		Map<EntityId, Entity> fetchedEntities = new HashMap<>();
		if (elements == null) {
			return fetchedEntities;
		}

		for (int i = 0; i < elements.length(); i++) {
			JSONObject element = elements.getJSONObject(i);
			if ("node".equals(element.optString("type"))) {
				long nodeId = element.getLong("id");
				double lat = element.getDouble("lat");
				double lon = element.getDouble("lon");
				Node node = new Node(lat, lon, nodeId);
				if (ctx != null) {
					long nid = ctx.convertId(node);
					node = new Node(node.getLatitude(), node.getLongitude(), nid);
				}
				fetchedEntities.put(new EntityId(Entity.EntityType.NODE, nodeId), node);
			}
		}

		for (int i = 0; i < elements.length(); i++) {
			JSONObject element = elements.getJSONObject(i);
			if ("way".equals(element.optString("type"))) {
				long wayId = element.getLong("id");
				JSONArray nodeIds = element.optJSONArray("nodes");
				JSONArray geoms = element.optJSONArray("geometry");

				long targetId = internalIdByOsmId == null
						? wayId : internalIdByOsmId.getOrDefault(wayId, wayId);
				EntityId key = new EntityId(Entity.EntityType.WAY, targetId);
				// a member absent from the extract keeps its OSM id, and its decoded id (id >> SHIFT_ID) may be
				// another existing way: the way with exactly the asked id wins, in any order of the answer
				if (targetId != wayId && fetchedEntities.containsKey(key)) {
					continue;
				}
				Way way = new Way(targetId);
				JSONObject tags = withTags ? element.optJSONObject("tags") : null;
				if (tags != null) {
					for (String k : tags.keySet()) {
						way.putTag(k, tags.getString(k));
					}
				}
				if (nodeIds != null) {
					for (int j = 0; j < nodeIds.length(); j++) {
						long nodeId = nodeIds.getLong(j);
						Node node = (Node) fetchedEntities.get(new EntityId(Entity.EntityType.NODE, nodeId));
						if (node == null && geoms != null && j < geoms.length()) {
							double lat = geoms.getJSONObject(j).getDouble("lat");
							double lon = geoms.getJSONObject(j).getDouble("lon");
							node = new Node(lat, lon, nodeId);
							if (ctx != null) {
								long nid = ctx.convertId(node);
								node = new Node(node.getLatitude(), node.getLongitude(), nid);
							}
						}
						if (node != null) {
							way.addNode(node);
						}
					}
				}
				fetchedEntities.put(key, way);
			}
		}
		return fetchedEntities;
	}

	public void fetchRelationMembers(Relation relation, OsmDbAccessorContext ctx, Long lastModifiedDate) {
		if (relation == null) {
			return;
		}
		long startTime = System.currentTimeMillis();
		String dateHeader = buildDateHeader(lastModifiedDate);
		String query = "[out:json]" + dateHeader + ";relation(" + relation.getId() + "); out body;";

		JSONArray elements = executeOverpassQuery(query);
		if (elements == null) {
			return;
		}

		for (int i = 0; i < elements.length(); i++) {
			JSONObject el = elements.getJSONObject(i);
			if ("relation".equals(el.optString("type")) && el.getLong("id") == relation.getId()) {
				JSONArray members = el.optJSONArray("members");
				if (members != null) {
					for (int j = 0; j < members.length(); j++) {
						JSONObject m = members.getJSONObject(j);
						String type = m.getString("type");
						long ref = m.getLong("ref");
						String role = m.optString("role", "");

						Entity memberEntity = null;
						if ("way".equals(type)) {
							memberEntity = new Way(ref);
						} else if ("node".equals(type)) {
							memberEntity = new Node(0, 0, ref);
						} else if ("relation".equals(type)) {
							memberEntity = new Relation(ref);
						}

						if (memberEntity != null) {
							relation.addMember(memberEntity.getId(), EntityType.valueOf(memberEntity), role);
						}
					}
				}
				break;
			}
		}
		log.info(String.format("Fetched %d members for relation %d (%.2f sec)",
				relation.getMembers().size(), relation.getId(), (System.currentTimeMillis() - startTime) / 1e3));
	}

	public void fetchCompleteGeometry(Way w, OsmDbAccessorContext ctx, Long lastModifiedDate) {
		if (w == null) {
			return;
		}
		long startTime = System.currentTimeMillis();
		String dateHeader = buildDateHeader(lastModifiedDate);
		String query = "[out:json]" + dateHeader + ";way(" + w.getId() + "); out geom;";

		JSONArray elements = executeOverpassQuery(query);
		Map<EntityId, Entity> entities = parseEntities(elements, ctx);
		Way fetchedWay = (Way) entities.get(new EntityId(Entity.EntityType.WAY, w.getId()));
		if (fetchedWay != null) {
			for (Node n : fetchedWay.getNodes()) {
				w.addNode(n);
			}
		}
		log.info(String.format("Fetched geometry for way %d (%.2f sec)", w.getId(),
				(System.currentTimeMillis() - startTime) / 1e3));
	}

	public void fetchCompleteGeometry(Way w) {
		fetchCompleteGeometry(w, null, null);
	}

	public void fetchCompleteGeometryRelation(Relation relation, OsmDbAccessorContext ctx, Long lastModifiedDate) {
		fetchCompleteGeometryRelation(relation, ctx, lastModifiedDate, false);
	}

	/**
	 * @param withTags fetched member ways also get their tags (e.g. oneway for turn restrictions)
	 */
	public void fetchCompleteGeometryRelation(Relation relation, OsmDbAccessorContext ctx, Long lastModifiedDate,
			boolean withTags) {
		if (relation == null) {
			return;
		}
		if (relation.getMembers() == null || relation.getMembers().isEmpty()) {
			fetchRelationMembers(relation, ctx, lastModifiedDate);
		}

		List<Long> wayIdsToFetch = getIncompleteWayIdsForRelation(relation);
		if (wayIdsToFetch.isEmpty()) {
			return;
		}

		long startTime = System.currentTimeMillis();

		Map<Long, Long> internalIdByOsmId = osmIdsToAsk(wayIdsToFetch);
		JSONArray elements = queryWays(internalIdByOsmId.keySet(), buildDateHeader(lastModifiedDate));
		Map<EntityId, Entity> fetchedEntities = parseEntities(elements, ctx, internalIdByOsmId, withTags);

		relation.initializeLinks(fetchedEntities);

		log.info(String.format("Fetched %d member ways for relation %d (%.2f sec)",
				wayIdsToFetch.size(), relation.getId(), (System.currentTimeMillis() - startTime) / 1e3));

		List<Long> stillIncomplete = getIncompleteWayIdsForRelation(relation);
		if (!stillIncomplete.isEmpty()) {
			log.warn(String.format("Relation %d: %d of %d fetched ways are still unresolved, e.g. %s"
							+ " (elements returned: %d)",
					relation.getId(), stillIncomplete.size(), wayIdsToFetch.size(),
					stillIncomplete.subList(0, Math.min(5, stillIncomplete.size())),
					elements == null ? -1 : elements.length()));
		}
	}

	/**
	 * Member ids here are already in OsmAnd's internal encoding - OsmDbCreator.convertId() shifts every positive
	 * OSM id left by ObfConstants.SHIFT_ID and packs a geohash into the low bits. Asking Overpass for those (way
	 * 99214274955 rather than way 1550223046) simply finds nothing, the relation stays incomplete and, before this,
	 * was dropped whole. Ask for the decoded ids and remember which internal id each one belongs to.
	 * @return internal id by the OSM id to ask for
	 */
	private static Map<Long, Long> osmIdsToAsk(Collection<Long> internalIds) {
		Map<Long, Long> internalIdByOsmId = new LinkedHashMap<>();
		for (Long internalId : internalIds) {
			internalIdByOsmId.putIfAbsent(internalId, internalId);
			long decoded = internalId >> ObfConstants.SHIFT_ID;
			if (decoded > 0) {
				internalIdByOsmId.putIfAbsent(decoded, internalId);
			}
		}
		return internalIdByOsmId;
	}

	private static String wayQuery(Collection<Long> osmIds, String dateHeader) {
		return "[out:json][timeout:900]" + dateHeader + ";way(id:"
				+ String.join(",", osmIds.stream().map(String::valueOf).toArray(String[]::new)) + "); out geom;";
	}

	/**
	 * Asks Overpass for the missing member ways of many relations at once, in batches: a relation pass with a
	 * request per relation spends minutes on an OsmAnd Live file. fetchCompleteGeometryRelation() then takes the
	 * ways from here and asks Overpass only for the ones not asked yet.
	 * @param absentWays member ids of ways absent from the database: they keep the OSM id, and their decoded id
	 *                   (id >> SHIFT_ID) is someone else's way, not asked
	 * @param incompleteWays member ids of ways in the database with nodes missing: geohash ids, the decoded id is
	 *                       the OSM id
	 */
	public void prefetchWays(Collection<Long> absentWays, Collection<Long> incompleteWays, Long lastModifiedDate)
			throws InterruptedException {
		clearPrefetched();
		if (!isOverpassConfigured() || (absentWays.isEmpty() && incompleteWays.isEmpty())) {
			return;
		}
		long startTime = System.currentTimeMillis();
		String dateHeader = buildDateHeader(lastModifiedDate);
		Set<Long> ask = new LinkedHashSet<>(absentWays);
		Set<Long> notAsked = new HashSet<>();
		for (Long id : absentWays) {
			notAsked.add(id >> ObfConstants.SHIFT_ID);
		}
		for (Long id : incompleteWays) {
			ask.add(id >> ObfConstants.SHIFT_ID);
			notAsked.add(id);
		}
		notAsked.removeAll(ask);
		List<Long> ids = new ArrayList<>(ask);
		List<List<Long>> batches = new ArrayList<>();
		for (int i = 0; i < ids.size(); i += PREFETCH_BATCH) {
			batches.add(ids.subList(i, Math.min(ids.size(), i + PREFETCH_BATCH)));
		}
		ExecutorService pool = Executors.newFixedThreadPool(PREFETCH_THREADS);
		try {
			List<Future<JSONArray>> answers = new ArrayList<>();
			for (List<Long> batch : batches) {
				answers.add(pool.submit(() -> executeOverpassQuery(wayQuery(batch, dateHeader))));
			}
			for (int i = 0; i < batches.size(); i++) {
				JSONArray elements = answers.get(i).get();
				if (elements == null) {
					// not marked as asked: fetchCompleteGeometryRelation() asks for them again
					continue;
				}
				for (int j = 0; j < elements.length(); j++) {
					JSONObject element = elements.getJSONObject(j);
					if ("way".equals(element.optString("type"))) {
						prefetchedWays.put(element.getLong("id"), element);
					}
				}
				prefetchedIds.addAll(batches.get(i));
			}
		} catch (ExecutionException e) {
			log.error("Prefetch from Overpass failed", e);
		} finally {
			pool.shutdown();
		}
		prefetchedIds.addAll(notAsked);
		prefetchedDate = dateHeader;
		log.info(String.format("Prefetched %d of %d member ways in %d requests (%.2f sec)", prefetchedWays.size(),
				ids.size(), batches.size(), (System.currentTimeMillis() - startTime) / 1e3));
	}

	public void clearPrefetched() {
		prefetchedWays.clear();
		prefetchedIds.clear();
		prefetchedDate = null;
	}

	// the ways in ascending id order, as Overpass answers: a way with an exactly asked id comes after a decoded one
	private JSONArray queryWays(Collection<Long> osmIds, String dateHeader) {
		if (!dateHeader.equals(prefetchedDate)) {
			return executeOverpassQuery(wayQuery(osmIds, dateHeader));
		}
		List<Long> missing = new ArrayList<>();
		Map<Long, JSONObject> res = new TreeMap<>();
		for (Long id : osmIds) {
			if (!prefetchedIds.contains(id)) {
				missing.add(id);
			} else if (prefetchedWays.containsKey(id)) {
				res.put(id, prefetchedWays.get(id));
			}
		}
		JSONArray fetched = missing.isEmpty() ? null : executeOverpassQuery(wayQuery(missing, dateHeader));
		for (int j = 0; fetched != null && j < fetched.length(); j++) {
			JSONObject element = fetched.getJSONObject(j);
			if ("way".equals(element.optString("type"))) {
				res.put(element.getLong("id"), element);
			}
		}
		return new JSONArray(res.values());
	}

	public List<Long> getIncompleteWayIdsForRelation(Relation relation) {
		List<Long> wayIdsToFetch = new ArrayList<>();
		if (relation == null || relation.getMembers() == null) {
			return wayIdsToFetch;
		}
		for (RelationMember member : relation.getMembers()) {
			if (member.getEntity() instanceof Way || member.getEntityId().getType() == Entity.EntityType.WAY) {
				long wayId = member.getEntity() != null ? member.getEntity().getId() : member.getEntityId().getId();
				Way way = member.getEntity() instanceof Way ? (Way) member.getEntity() : null;

				boolean hasNullNodes = false;
				if (way == null || way.getNodeIds().isEmpty() || way.getNodes().size() != way.getNodeIds().size()) {
					hasNullNodes = true;
				} else {
					for (Node node : way.getNodes()) {
						if (node == null) {
							hasNullNodes = true;
							break;
						}
					}
				}
				if (hasNullNodes) {
					wayIdsToFetch.add(wayId);
				}
			}
		}
		return wayIdsToFetch;
	}
}