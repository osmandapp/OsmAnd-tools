package net.osmand.server.api.turnlanes;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileDescriptor;
import java.io.FileOutputStream;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.io.RandomAccessFile;
import java.lang.reflect.Array;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Drives the trips of a dataset on an OsmAndMapCreator build, in a JVM of its own: {@code java -cp
 * <this class>:<build>/lib/* net.osmand.server.api.turnlanes.TurnLanesRunner <profile> <memory MB>}. The server's own
 * code is driven by the same class inside the server.
 *
 * It names no OsmAnd class, so it loads against a build of any year - the routing API has changed under it
 * (searchRoute returned a List until 2023, a RouteCalcResult since) - and nothing of the server: the class file is
 * all it takes.
 *
 * stdin, a trip per line: {@code num<TAB>obf path<TAB>lat, lon<TAB>lat, lon<TAB>left side[<TAB>route]}. With a route
 * (TurnLanesContext.route) the build does not look for its own: it only tells the turns and the lanes of that one.
 * stdout, a line per trip: {@code {"num":"1","steps":[{"in":123,"out":456,"node":"lat, lon","turn":"TL",
 * "lanes":"+TL|C","mute":false,"dist":120,"trace":["TL:+TL|C", ...]}, ...],"traceOk":true}} or {@code {"num":"1",
 * "error":"..."}}. A step is every move from one road to the next; turn and dist, the metres to the next instruction
 * or to the finish, are there when it has an instruction.
 *
 * The trace is the instruction of the step after each stage of RouteResultPreparation.prepareTurnResults
 * ({@link #STAGES}), the stages replayed on the trip's route; none when no stage gave any. traceOk says the replay
 * ended where the build did; a build whose stages are not these gives a traceError and no trace. A route that can not be
 * given to the build is a routeError: nothing the build said.
 *
 * One class file only, {@link TurnLanesBuilds} copies it to the build: no nested classes here.
 */
public class TurnLanesRunner {

	/** RouteResultPreparation.prepareTurnResults, in its order; the first one is called for each segment */
	static final String[] STAGES = {"getTurnInfo", "determineTurnsToMerge", "ignorePrecedingStraightsOnSameIntersection",
			"justifyUTurns", "avoidKeepForThroughMoving", "muteAndRemoveTurns"};

	/** RoutingContext.loadRouteSegment: the limit of the configuration */
	private static final long GIVEN_MEMORY = 0;

	private final String profile;
	private final int memoryMb;
	private final Class<?> latLonClass;
	private final Class<?> readerClass;
	private final Object frontEnd;
	private Object reader;
	private String readerPath;
	/** the routing context of the last trip: the stages need it */
	private Object lastCtx;

	TurnLanesRunner(String profile, int memoryMb) throws ReflectiveOperationException {
		this.profile = profile;
		this.memoryMb = memoryMb;
		latLonClass = Class.forName("net.osmand.data.LatLon");
		readerClass = Class.forName("net.osmand.binary.BinaryMapIndexReader");
		frontEnd = Class.forName("net.osmand.router.RoutePlannerFrontEnd").getConstructor().newInstance();
	}

	public static void main(String[] args) throws Exception {
		PrintStream out = new PrintStream(new FileOutputStream(FileDescriptor.out), true, "UTF-8");
		// the router prints as it goes: keep that out of the answers
		System.setOut(System.err);
		TurnLanesRunner runner = new TurnLanesRunner(args[0], Integer.parseInt(args[1]));
		BufferedReader in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
		for (String line; (line = in.readLine()) != null; ) {
			if (!line.isEmpty()) {
				out.println(runner.drive(line));
			}
		}
		runner.closeReader();
	}

	/** the answer of a trip, a line each */
	String drive(String trip) {
		String[] p = trip.split("\t");
		StringBuilder sb = new StringBuilder("{\"num\":").append(json(p[0]));
		try {
			boolean leftSide = Boolean.parseBoolean(p[4]);
			List<?> route = p.length > 5 ? route(p[1], leftSide, p[5]) : route(p[1], p[2], p[3], leftSide);
			if (route == null) {
				sb.append(",\"error\":\"No route\"");
			} else {
				// the answers are written before the trace: the stages are replayed on this very route
				List<String> steps = new ArrayList<>();
				for (int i = 1; i < route.size(); i++) {
					steps.add(step(route, i));
				}
				StringBuilder end = new StringBuilder();
				Map<Integer, String[]> trace = trace(route, leftSide, end);
				sb.append(",\"steps\":[");
				for (int i = 1; i < route.size(); i++) {
					sb.append(i == 1 ? "{" : ",{").append(steps.get(i - 1));
					appendTrace(sb, trace.get(i));
					sb.append('}');
				}
				sb.append(']').append(end);
			}
		} catch (IllegalStateException e) {
			// of route(): what the build throws comes in an InvocationTargetException
			e.printStackTrace();
			sb.append(",\"routeError\":").append(json(e.getMessage()));
		} catch (Throwable e) {
			Throwable t = cause(e);
			t.printStackTrace();
			sb.append(",\"error\":").append(json(t.getClass().getSimpleName() + ": " + t.getMessage()));
		}
		return sb.append('}').toString();
	}

	/** the fields of a step, without the trace */
	private static String step(List<?> route, int i) throws Exception {
		StringBuilder sb = new StringBuilder();
		Object in = route.get(i - 1), out = route.get(i), node = call(out, "getStartPoint");
		sb.append("\"in\":").append(osmId(call(in, "getObject"))).append(",\"out\":")
				.append(osmId(call(out, "getObject"))).append(",\"node\":\"").append(String.format(Locale.ROOT,
						"%.6f, %.6f", call(node, "getLatitude"), call(node, "getLongitude"))).append('"');
		Object turn = call(out, "getTurnType");
		if (turn != null) {
			String lanes = lanes(turn);
			double dist = 0;
			for (int k = i; k < route.size() && (k == i || call(route.get(k), "getTurnType") == null); k++) {
				dist += ((Number) call(route.get(k), "getDistance")).doubleValue();
			}
			sb.append(",\"turn\":").append(json((String) call(turn, "toXmlString")));
			if (lanes != null) {
				sb.append(",\"lanes\":").append(json(lanes));
			}
			sb.append(",\"mute\":").append(skipToSpeak(turn)).append(",\"dist\":").append(Math.round(dist));
		}
		return sb.toString();
	}

	private static void appendTrace(StringBuilder sb, String[] trace) {
		if (trace != null) {
			sb.append(",\"trace\":[");
			for (int s = 0; s < trace.length; s++) {
				sb.append(s == 0 ? "" : ",").append(json(trace[s]));
			}
			sb.append(']');
		}
	}

	private static Throwable cause(Throwable e) {
		return e instanceof InvocationTargetException && e.getCause() != null ? e.getCause() : e;
	}

	private static String json(String s) {
		StringBuilder sb = new StringBuilder("\"");
		for (char c : String.valueOf(s).toCharArray()) {
			switch (c) {
				case '"' -> sb.append("\\\"");
				case '\\' -> sb.append("\\\\");
				case '\n' -> sb.append("\\n");
				case '\r' -> sb.append("\\r");
				case '\t' -> sb.append("\\t");
				default -> {
					if (c < 0x20) {
						sb.append(String.format("\\u%04x", (int) c));
					} else {
						sb.append(c);
					}
				}
			}
		}
		return sb.append('"').toString();
	}

	/** the drives come map by map: one map open at a time */
	private Object reader(String path) throws Exception {
		if (!path.equals(readerPath)) {
			closeReader();
			File f = new File(path);
			reader = readerClass.getConstructor(RandomAccessFile.class, File.class)
					.newInstance(new RandomAccessFile(f, "r"), f);
			readerPath = path;
		}
		return reader;
	}

	void closeReader() throws ReflectiveOperationException {
		if (reader != null) {
			readerClass.getMethod("close").invoke(reader);
			reader = null;
			readerPath = null;
		}
	}

	private Object latLon(String s) throws Exception {
		String[] p = s.split(",");
		return latLonClass.getConstructor(double.class, double.class)
				.newInstance(Double.parseDouble(p[0].trim()), Double.parseDouble(p[1].trim()));
	}

	private List<?> route(String obf, String from, String to, boolean leftSide) throws Exception {
		Object readers = Array.newInstance(readerClass, 1);
		Array.set(readers, 0, reader(obf));
		Object ctx = context(readers, leftSide);
		lastCtx = ctx;
		Method search = null;
		for (Method m : frontEnd.getClass().getMethods()) {
			if (m.getName().equals("searchRoute") && m.getParameterCount() == 4
					&& m.getParameterTypes()[1] == latLonClass) {
				search = m;
			}
		}
		if (search == null) {
			throw new NoSuchMethodException("RoutePlannerFrontEnd.searchRoute(ctx, LatLon, LatLon, List)");
		}
		Object result = search.invoke(frontEnd, ctx, latLon(from), latLon(to), null);
		return list(result);
	}

	/** of a List until 2023, of a RouteCalcResult carrying it since */
	private static List<?> list(Object result) throws Exception {
		List<?> route = result == null || result instanceof List ? (List<?>) result
				: (List<?>) result.getClass().getMethod("getList").invoke(result);
		return route == null || route.isEmpty() ? null : route;
	}

	/**
	 * The route given: its roads are taken from the map, the rest is done by the build as after its own search
	 * (RoutePlannerFrontEnd.searchRouteInternalPrepare, searchRouteImpl).
	 */
	private List<?> route(String obf, boolean leftSide, String given) throws Exception {
		Object readers = Array.newInstance(readerClass, 1);
		Array.set(readers, 0, reader(obf));
		Object ctx = context(readers, leftSide);
		lastCtx = ctx;
		Class<?> road = Class.forName("net.osmand.binary.RouteDataObject");
		Constructor<?> piece = Class.forName("net.osmand.router.RouteSegmentResult").getConstructor(road, int.class, int.class);
		String[] pieces = given.split(" ");
		String[] first = pieces[2].split(",");
		int x = Integer.parseInt(first[0]), y = Integer.parseInt(first[1]);
		List<Object> found = new ArrayList<>();
		for (int i = 3; i < pieces.length; i++) {
			String[] p = pieces[i].split(":");
			int start = Integer.parseInt(p[1]), end = Integer.parseInt(p[2]);
			Object o = road(ctx, x, y, Long.parseLong(p[0]), start);
			if (o == null || end >= (Integer) call(o, "getPointsLength")) {
				throw new IllegalStateException("No road " + pieces[i] + " of the route for this build");
			}
			found.add(piece.newInstance(o, start, end));
			x = (Integer) road.getMethod("getPoint31XTile", int.class).invoke(o, end);
			y = (Integer) road.getMethod("getPoint31YTile", int.class).invoke(o, end);
		}
		Class<?> prep = Class.forName("net.osmand.router.RouteResultPreparation");
		Method prepare, precise = null;
		try {
			prepare = prep.getMethod("prepareResult", ctx.getClass(), List.class);
		} catch (NoSuchMethodException e) {
			throw new IllegalStateException("This build can not be given a route: no RouteResultPreparation.prepareResult(ctx, List)");
		}
		for (Method m : frontEnd.getClass().getDeclaredMethods()) {
			if (m.getName().equals("makeStartEndPointsPrecise") && m.getParameterCount() == 5) {
				precise = m;
			}
		}
		if (precise == null) {
			throw new IllegalStateException("This build can not be given a route: no RoutePlannerFrontEnd.makeStartEndPointsPrecise");
		}
		Object result = prepare.invoke(prep.getConstructor().newInstance(), ctx, found);
		precise.setAccessible(true);
		precise.invoke(frontEnd, ctx, result, latLon31(pieces[0]), latLon31(pieces[1]), null);
		return list(result);
	}

	private Object latLon31(String xy) throws Exception {
		String[] p = xy.split(",");
		Class<?> utils = Class.forName("net.osmand.util.MapUtils");
		return latLonClass.getConstructor(double.class, double.class).newInstance(
				utils.getMethod("get31LatitudeY", int.class).invoke(null, Integer.parseInt(p[1])),
				utils.getMethod("get31LongitudeX", int.class).invoke(null, Integer.parseInt(p[0])));
	}

	/** the road that has this point of it there, as the router sees it */
	private static Object road(Object ctx, int x, int y, long id, int point) throws Exception {
		Object s = ctx.getClass().getMethod("loadRouteSegment", int.class, int.class, long.class)
				.invoke(ctx, x, y, GIVEN_MEMORY);
		for (; s != null; s = call(s, "getNext")) {
			Object road = call(s, "getRoad");
			if ((Long) call(road, "getId") == id && ((Number) call(s, "getSegmentStart")).intValue() == point) {
				return road;
			}
		}
		return null;
	}

	private Object context(Object readers, boolean leftSide) throws Exception {
		Class<?> config = Class.forName("net.osmand.router.RoutingConfiguration");
		Object builder = config.getMethod("getDefault").invoke(null);
		Map<String, String> params = new HashMap<>();
		params.put(profile, "true");
		int memory = memoryMb;
		int nativeMemory = defaultLimit(config, "DEFAULT_NATIVE_MEMORY_LIMIT", 256);
		Object cfg;
		Class<?> limitsClass;
		try {
			limitsClass = Class.forName("net.osmand.router.RoutingConfiguration$RoutingMemoryLimits");
		} catch (ClassNotFoundException e) {
			limitsClass = null; // before 2022: the limit is a plain number of megabytes
		}
		if (limitsClass == null) {
			try {
				cfg = builder.getClass().getMethod("build", String.class, int.class, Map.class)
						.invoke(builder, profile, memory, params);
			} catch (NoSuchMethodException e) {
				cfg = builder.getClass().getMethod("build", String.class, int.class).invoke(builder, profile, memory);
			}
		} else {
			Object limits = null;
			for (Constructor<?> c : limitsClass.getConstructors()) {
				Class<?>[] t = c.getParameterTypes();
				if (t.length == 2 && t[0] == int.class) {
					limits = c.newInstance(memory, nativeMemory);
				} else if (t.length == 2 && t[0] == long.class) {
					limits = c.newInstance((long) memory, (long) nativeMemory);
				}
			}
			try {
				cfg = builder.getClass().getMethod("build", String.class, limitsClass, Map.class)
						.invoke(builder, profile, limits, params);
			} catch (NoSuchMethodException e) {
				cfg = builder.getClass().getMethod("build", String.class, limitsClass)
						.invoke(builder, profile, limits);
			}
		}
		Class<?> nativeLib = Class.forName("net.osmand.NativeLibrary");
		Object ctx;
		try {
			Class<?> mode = Class.forName("net.osmand.router.RoutePlannerFrontEnd$RouteCalculationMode");
			Object normal = mode.getField("NORMAL").get(null);
			ctx = frontEnd.getClass().getMethod("buildRoutingContext", config, nativeLib, readers.getClass(), mode)
					.invoke(frontEnd, cfg, null, readers, normal);
		} catch (ClassNotFoundException | NoSuchMethodException e) {
			ctx = frontEnd.getClass().getMethod("buildRoutingContext", config, nativeLib, readers.getClass())
					.invoke(frontEnd, cfg, null, readers);
		}
		try {
			ctx.getClass().getField("leftSideNavigation").setBoolean(ctx, leftSide);
		} catch (NoSuchFieldException e) {
			// an old build: right-hand everywhere
		}
		return ctx;
	}

	private static int defaultLimit(Class<?> config, String field, int fallback) {
		try {
			return ((Number) config.getField(field).get(null)).intValue();
		} catch (ReflectiveOperationException e) {
			return fallback;
		}
	}

	/** the instruction as one string, "" when there is none */
	private static String value(Object turn) throws Exception {
		if (turn == null) {
			return "";
		}
		String lanes = lanes(turn);
		return (skipToSpeak(turn) ? "[MUTE] " : "") + call(turn, "toXmlString") + (lanes == null ? "" : ":" + lanes);
	}

	private static String lanes(Object turn) throws Exception {
		int[] lanes = (int[]) call(turn, "getLanes");
		return lanes == null ? null : lanesToString(turn.getClass(), lanes);
	}

	/**
	 * Replays the stages of prepareTurnResults on the route, over the build's own turns.
	 *
	 * @param end gets traceOk or traceError
	 * @return segment index -> its instruction after each stage, without the segments that never had one
	 */
	private Map<Integer, String[]> trace(List<?> route, boolean leftSide, StringBuilder end) throws Exception {
		List<String> own = new ArrayList<>();
		for (Object segment : route) {
			own.add(value(call(segment, "getTurnType")));
		}
		try {
			Map<Integer, String[]> trace = replayStages(route, leftSide);
			boolean ok = true;
			for (int i = 1; i < route.size(); i++) {
				ok &= own.get(i).equals(value(call(route.get(i), "getTurnType")));
			}
			end.append(",\"traceOk\":").append(ok);
			return trace;
		} catch (Throwable e) {
			Throwable t = cause(e);
			end.append(",\"traceError\":").append(json(t.getClass().getSimpleName() + ": " + t.getMessage()));
			return new HashMap<>();
		}
	}

	private Map<Integer, String[]> replayStages(List<?> route, boolean leftSide) throws Exception {
		Class<?> prepClass = Class.forName("net.osmand.router.RouteResultPreparation");
		Object prep = prepClass.getConstructor().newInstance();
		Method[] stages = new Method[STAGES.length];
		for (int s = 0; s < STAGES.length; s++) {
			stages[s] = stage(prepClass, STAGES[s]);
		}
		Map<Integer, String[]> trace = new HashMap<>();
		for (Object segment : route) {
			setTurnType(segment, null);
		}
		for (int s = 0; s < STAGES.length; s++) {
			if (s == 0) {
				for (int i = 0; i < route.size(); i++) {
					setTurnType(route.get(i), stages[0].invoke(prep, args(stages[0], route, i, leftSide)));
				}
			} else {
				stages[s].invoke(prep, args(stages[s], route, -1, leftSide));
			}
			for (int i = 1; i < route.size(); i++) {
				String v = value(call(route.get(i), "getTurnType"));
				String[] row = trace.get(i);
				if (row == null && !v.isEmpty()) {
					row = new String[STAGES.length];
					Arrays.fill(row, "");
					trace.put(i, row);
				}
				if (row != null) {
					row[s] = v;
				}
			}
		}
		return trace;
	}

	private static Method stage(Class<?> c, String name) throws NoSuchMethodException {
		for (Class<?> k = c; k != null; k = k.getSuperclass()) {
			for (Method m : k.getDeclaredMethods()) {
				if (m.getName().equals(name) && !Modifier.isStatic(m.getModifiers())) {
					m.setAccessible(true);
					return m;
				}
			}
		}
		throw new NoSuchMethodException("RouteResultPreparation." + name);
	}

	/** a stage's arguments by their types: the route, the segment index, the side, the routing context */
	private Object[] args(Method m, List<?> route, int i, boolean leftSide) throws NoSuchMethodException {
		Class<?>[] t = m.getParameterTypes();
		Object[] a = new Object[t.length];
		for (int k = 0; k < t.length; k++) {
			if (List.class.isAssignableFrom(t[k])) {
				a[k] = route;
			} else if (t[k] == int.class && i >= 0) {
				a[k] = i;
			} else if (t[k] == boolean.class) {
				a[k] = leftSide;
			} else if (lastCtx != null && t[k].isInstance(lastCtx)) {
				a[k] = lastCtx;
			} else {
				throw new NoSuchMethodException(m + ": no argument for " + t[k].getSimpleName());
			}
		}
		return a;
	}

	private static void setTurnType(Object segment, Object turn) throws Exception {
		for (Method m : segment.getClass().getMethods()) {
			if (m.getName().equals("setTurnType") && m.getParameterCount() == 1) {
				m.invoke(segment, turn);
				return;
			}
		}
		throw new NoSuchMethodException("RouteSegmentResult.setTurnType");
	}

	/** TurnType.lanesToString, which builds before 2020 do not have: the same, from the build's own lane bits */
	private static String lanesToString(Class<?> turnType, int[] lanes) throws Exception {
		try {
			return (String) turnType.getMethod("lanesToString", int[].class).invoke(null, (Object) lanes);
		} catch (NoSuchMethodException e) {
			// below
		}
		Method valueOf = turnType.getMethod("valueOf", int.class, boolean.class);
		Method xml = turnType.getMethod("toXmlString");
		String[] parts = {"getPrimaryTurn", "getSecondaryTurn", "getTertiaryTurn"};
		StringBuilder s = new StringBuilder();
		for (int h = 0; h < lanes.length; h++) {
			if (h > 0) {
				s.append('|');
			}
			if (lanes[h] % 2 == 1) {
				s.append('+');
			}
			for (int i = 0; i < parts.length; i++) {
				int t = (Integer) turnType.getMethod(parts[i], int.class).invoke(null, lanes[h]);
				if (i == 0 && t == 0) {
					t = 1; // an unmarked lane reads as straight on
				} else if (t == 0) {
					continue;
				}
				s.append(i == 0 ? "" : ",").append(xml.invoke(valueOf.invoke(null, t, false)));
			}
		}
		return s.toString();
	}

	/** builds that did not mute anything have no such flag */
	private static boolean skipToSpeak(Object turn) throws Exception {
		try {
			return Boolean.TRUE.equals(turn.getClass().getMethod("isSkipToSpeak").invoke(turn));
		} catch (NoSuchMethodException e) {
			return false;
		}
	}

	private static Object call(Object o, String method) throws Exception {
		return o.getClass().getMethod(method).invoke(o);
	}

	private static long osmId(Object road) throws Exception {
		try {
			Class<?> obf = Class.forName("net.osmand.binary.ObfConstants");
			return (Long) obf.getMethod("getOsmObjectId", road.getClass()).invoke(null, road);
		} catch (ClassNotFoundException | NoSuchMethodException e) {
			// before ObfConstants: the id is the osm one shifted by six bits
			return ((Long) call(road, "getId")) >> 6;
		}
	}
}
