package net.osmand.server.api.services;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

public class StorageServiceDeleteOnRollbackTest {

	private final StorageService storage = spy(new StorageService());

	@Before
	public void setUp() {
		doNothing().when(storage).deleteFile(anyString(), anyString(), anyString());
	}

	@After
	public void tearDown() {
		if (TransactionSynchronizationManager.isSynchronizationActive()) {
			TransactionSynchronizationManager.clearSynchronization();
		}
	}

	@Test
	public void rollbackDeletesTheFile() {
		TransactionSynchronizationManager.initSynchronization();

		storage.deleteFileOnRollback("s3", "user-1", "GPX/Other/1-track.gpx.gz");
		completeTransaction(TransactionSynchronization.STATUS_ROLLED_BACK);

		verify(storage).deleteFile("s3", "user-1", "GPX/Other/1-track.gpx.gz");
	}

	@Test
	public void commitKeepsTheFile() {
		TransactionSynchronizationManager.initSynchronization();

		storage.deleteFileOnRollback("s3", "user-1", "GPX/Other/1-track.gpx.gz");
		completeTransaction(TransactionSynchronization.STATUS_COMMITTED);

		verify(storage, never()).deleteFile(anyString(), anyString(), anyString());
	}

	@Test
	public void outsideTransactionNothingIsRegistered() {
		storage.deleteFileOnRollback("s3", "user-1", "GPX/Other/1-track.gpx.gz");

		verify(storage, never()).deleteFile(anyString(), anyString(), anyString());
	}

	private static void completeTransaction(int status) {
		for (TransactionSynchronization synchronization : TransactionSynchronizationManager.getSynchronizations()) {
			synchronization.afterCompletion(status);
		}
	}
}
