package net.osmand.server.tileManager;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

public class TileMemoryCache<T extends TileCacheProvider & Comparable<T>> {
	private final Map<String, T> cacheMap = new ConcurrentHashMap<>();
	private final Map<String, Object> lockMap = new ConcurrentHashMap<>();

	private static final int MAX_RUNTIME_IMAGE_CACHE_SIZE = 80;
	private static final int MAX_RUNTIME_TILES_CACHE_SIZE = 10000;

	private final AtomicLong lastCleanupTime = new AtomicLong(0);
	private static final long CLEANUP_INTERVAL_MILLIS = 10000;

	public T getTile(String key, TileProvider<T> provider) {
		return cacheMap.computeIfAbsent(key, provider::createTile);
	}

	public void put(String key, T tile) {
		cacheMap.put(key, tile);
	}

	public T get(String key) {
		return cacheMap.get(key);
	}

	public Object getLock(String tileId) {
		return lockMap.computeIfAbsent(tileId, k -> new Object());
	}

	public void removeLock(String tileId) {
		lockMap.remove(tileId);
	}

	public void conditionalCleanupCache() {
		long currentTime = System.currentTimeMillis();
		long lastTime = lastCleanupTime.get();
		if (currentTime - lastTime >= CLEANUP_INTERVAL_MILLIS && lastCleanupTime.compareAndSet(lastTime, currentTime)) {
			trimCache(); // single-thread call due to atomic lastCleanupTime
		}
	}

	private void trimCache() {
		List<T> sortedCache = new ArrayList<>(cacheMap.values());
		Collections.sort(sortedCache);
		List<T> imageTiles = new ArrayList<>();
		for (T tile : sortedCache) {
			if (tile.getTile() != null) {
				imageTiles.add(tile);
			}
		}
		if (imageTiles.size() >= MAX_RUNTIME_IMAGE_CACHE_SIZE) {
			for (int i = 0; i < MAX_RUNTIME_IMAGE_CACHE_SIZE / 2; i++) {
				T tile = imageTiles.get(i);
				tile.setTile(null);
			}
		}
		if (cacheMap.size() >= MAX_RUNTIME_TILES_CACHE_SIZE) {
			Iterator<T> it = sortedCache.iterator();
			while (cacheMap.size() >= MAX_RUNTIME_TILES_CACHE_SIZE / 2 && it.hasNext()) {
				T tile = it.next();
				cacheMap.remove(tile.getTileId());
			}
		}
	}

	public interface TileProvider<T> {
		T createTile(String key);
	}
}
