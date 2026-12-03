package net.osmand.server.api.operation.impl;

import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import net.osmand.server.api.operation.Operation;
import net.osmand.server.api.operation.OperationContext;

public abstract class AbstractParallelOperation<P> implements Operation<P> {

	protected static final int MAX_THREADS = 10;
	private static final long AWAIT_STEP_MS = 1000;

	protected static int clampThreads(Integer threads) {
		return threads == null ? 1 : Math.max(1, Math.min(MAX_THREADS, threads));
	}

	protected <T> void forEach(int threads, List<T> items, OperationContext ctx, Consumer<T> action) {
		if (threads <= 1) {
			for (T item : items) {
				if (ctx.isCancelled()) {
					break;
				}
				action.accept(item);
			}
			return;
		}
		ForkJoinPool pool = new ForkJoinPool(threads);
		AtomicBoolean failed = new AtomicBoolean();
		try {
			pool.submit(() -> items.parallelStream().forEach(item -> {
				if (ctx.isCancelled() || failed.get()) {
					return;
				}
				try {
					action.accept(item);
				} catch (RuntimeException e) {
					failed.set(true);
					throw e;
				}
			})).get();
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		} catch (ExecutionException e) {
			throw new IllegalStateException(e.getCause());
		} finally {
			pool.shutdown();
			awaitTermination(pool, ctx);
		}
	}

	private static void awaitTermination(ForkJoinPool pool, OperationContext ctx) {
		try {
			boolean terminated = false;
			while (!terminated && !ctx.isCancelled()) {
				terminated = pool.awaitTermination(AWAIT_STEP_MS, TimeUnit.MILLISECONDS);
			}
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}
	}
}
