package com.acertainbookstore.client.tests;

import static org.junit.Assert.*;

import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.Before;
import org.junit.Test;

import com.acertainbookstore.business.BookCopy;
import com.acertainbookstore.business.ImmutableStockBook;
import com.acertainbookstore.business.StockBook;
import com.acertainbookstore.business.TwoLevelLockingConcurrentCertainBookStore;
import com.acertainbookstore.utils.BookStoreException;

public class TwoLevelLockingTest {

	private TwoLevelLockingConcurrentCertainBookStore store;
	private static final int ISBN_1 = 1001;
	private static final int ISBN_2 = 1002;
	private static final int ISBN_3 = 1003;
	private static final int INITIAL_COPIES = 5000;

	@Before
	public void setUp() throws BookStoreException {
		store = new TwoLevelLockingConcurrentCertainBookStore();
		Set<StockBook> books = new HashSet<>();
		books.add(new ImmutableStockBook(ISBN_1, "Star Wars IV", "Lucas", 10f, INITIAL_COPIES, 0, 0, 0, false));
		books.add(new ImmutableStockBook(ISBN_2, "Star Wars V", "Lucas", 10f, INITIAL_COPIES, 0, 0, 0, false));
		books.add(new ImmutableStockBook(ISBN_3, "Star Wars VI", "Lucas", 10f, INITIAL_COPIES, 0, 0, 0, false));
		store.addBooks(books);
	}

	/** Assignment Test 1: Concurrent buyBooks and addCopies on the same set S. */
	@Test
	public void test1ConcurrentBuyAndAddCopies() throws Exception {
		int iterations = 1000;
		Set<BookCopy> batch = new HashSet<>(Arrays.asList(
				new BookCopy(ISBN_1, 1),
				new BookCopy(ISBN_2, 1),
				new BookCopy(ISBN_3, 1)));

		AtomicBoolean failed = new AtomicBoolean(false);

		Thread c1 = new Thread(() -> {
			try {
				for (int i = 0; i < iterations; i++) {
					store.buyBooks(batch);
				}
			} catch (Exception e) {
				e.printStackTrace();
				failed.set(true);
			}
		});

		Thread c2 = new Thread(() -> {
			try {
				for (int i = 0; i < iterations; i++) {
					store.addCopies(batch);
				}
			} catch (Exception e) {
				e.printStackTrace();
				failed.set(true);
			}
		});

		c1.start();
		c2.start();
		c1.join();
		c2.join();

		assertFalse("Unexpected exception in worker threads", failed.get());
		for (StockBook b : store.getBooks()) {
			assertEquals(INITIAL_COPIES, b.getNumCopies());
		}
	}

	/** Assignment Test 2: Consistent snapshots during concurrent buyBooks + addCopies. */
	@Test
	public void test2ConsistentSnapshots() throws Exception {
		int snapshotChecks = 2000;
		Set<BookCopy> trilogy = new HashSet<>(Arrays.asList(
				new BookCopy(ISBN_1, 2),
				new BookCopy(ISBN_2, 2),
				new BookCopy(ISBN_3, 2)));

		AtomicBoolean running = new AtomicBoolean(true);
		AtomicBoolean inconsistent = new AtomicBoolean(false);

		Thread c1 = new Thread(() -> {
			try {
				while (running.get()) {
					store.buyBooks(trilogy);
					store.addCopies(trilogy);
				}
			} catch (Exception e) {
				e.printStackTrace();
				inconsistent.set(true);
			}
		});

		Thread c2 = new Thread(() -> {
			try {
				for (int i = 0; i < snapshotChecks; i++) {
					List<StockBook> snapshot = store.getBooks();
					int cA = snapshot.get(0).getNumCopies();
					int cB = snapshot.get(1).getNumCopies();
					int cC = snapshot.get(2).getNumCopies();
					// All 3 must either be INITIAL_COPIES or INITIAL_COPIES - 2
					if (!(cA == cB && cB == cC && (cA == INITIAL_COPIES || cA == INITIAL_COPIES - 2))) {
						inconsistent.set(true);
						break;
					}
				}
			} finally {
				running.set(false);
			}
		});

		c1.start();
		c2.start();
		c1.join();
		c2.join();

		assertFalse("Observed inconsistent snapshot across books!", inconsistent.get());
	}

	/** Stress test: Opposite ISBN orderings & concurrent structural/item calls without deadlock. */
	@Test(timeout = 5000)
	public void test3NoDeadlockOppositeOrdering() throws Exception {
		int iterations = 1000;
		Set<BookCopy> forward = new HashSet<>(Arrays.asList(
				new BookCopy(ISBN_1, 1), new BookCopy(ISBN_2, 1), new BookCopy(ISBN_3, 1)));
		Set<BookCopy> reverse = new HashSet<>(Arrays.asList(
				new BookCopy(ISBN_3, 1), new BookCopy(ISBN_2, 1), new BookCopy(ISBN_1, 1)));

		Thread t1 = new Thread(() -> {
			try {
				for (int i = 0; i < iterations; i++) store.buyBooks(forward);
			} catch (BookStoreException e) { fail(e.getMessage()); }
		});

		Thread t2 = new Thread(() -> {
			try {
				for (int i = 0; i < iterations; i++) store.addCopies(reverse);
			} catch (BookStoreException e) { fail(e.getMessage()); }
		});

		t1.start();
		t2.start();
		t1.join();
		t2.join();

		for (StockBook b : store.getBooks()) {
			assertEquals(INITIAL_COPIES, b.getNumCopies());
		}
	}
}