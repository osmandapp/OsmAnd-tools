package net.osmand.server.controllers.user;

import java.io.IOException;
import java.util.Locale;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * How long every REST call of the turn-lanes page takes: one line per call with the method, the path, the status and
 * the time. The logger is "turnlanes.rest": set it to WARN to see only the slow calls, to OFF to see none.
 */
@Component
public class TurnLanesTraceFilter extends OncePerRequestFilter {

	private static final Log LOG = LogFactory.getLog("turnlanes.rest");
	private static final String PATH = "/admin/turn-lanes/";
	/** a call longer than it is a warning */
	static final long SLOW_MS = 1000;

	@Override
	protected boolean shouldNotFilter(HttpServletRequest request) {
		return !request.getRequestURI().startsWith(PATH);
	}

	@Override
	protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
			throws ServletException, IOException {
		long start = System.nanoTime();
		String failed = null;
		try {
			chain.doFilter(request, response);
		} catch (IOException | ServletException | RuntimeException e) {
			failed = e.getClass().getSimpleName();
			throw e;
		} finally {
			long ns = System.nanoTime() - start;
			long ms = ns / 1_000_000;
			String query = request.getQueryString();
			String line = request.getMethod() + " " + request.getRequestURI() + (query == null ? "" : "?" + query) + " ("
					+ (failed == null ? response.getStatus() : failed) + ") = " + String.format(Locale.US, "%.2f s", ns / 1e9);
			if (ms > SLOW_MS || failed != null) {
				LOG.warn(line);
			} else {
				LOG.info(line);
			}
		}
	}
}
