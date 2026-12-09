package com.acertainbookstore.client.tests;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicIntegerArray;

import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import com.acertainbookstore.business.Book;
import com.acertainbookstore.business.BookCopy;
import com.acertainbookstore.business.ImmutableStockBook;
import com.acertainbookstore.business.SingleLockConcurrentCertainBookStore;
import com.acertainbookstore.business.StockBook;
import com.acertainbookstore.business.TwoLevelLockingConcurrentCertainBookStore;
import com.acertainbookstore.interfaces.BookStore;
import com.acertainbookstore.interfaces.StockManager;
import com.acertainbookstore.utils.BookStoreConstants;
import com.acertainbookstore.utils.BookStoreException;

@RunWith(Parameterized.class)
public class ConcurrentBookStoreTest {
    private static final int ITERATIONS = 1000;
    private static final int READS = 2000;
    private static final int ROUNDS = 100;
    private static final int BUYERS = 4;
    private static final int INITIAL = ITERATIONS + 10;
    private static final Set<Integer> ISBNS = new HashSet<>(Arrays.asList(1001, 1002, 1003));
    private final boolean twoLevel;
    private BookStore store;
    private StockManager stock;

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> stores() {
        return Arrays.asList(new Object[][] {{false}, {true}});
    }

    public ConcurrentBookStoreTest(boolean twoLevel) {
        this.twoLevel = twoLevel;
    }

    @Before
    public void setUp() {
        if (twoLevel) {
            TwoLevelLockingConcurrentCertainBookStore instance = new TwoLevelLockingConcurrentCertainBookStore();
            store = instance;
            stock = instance;
        } else {
            SingleLockConcurrentCertainBookStore instance = new SingleLockConcurrentCertainBookStore();
            store = instance;
            stock = instance;
        }
    }

    private static StockBook book(int isbn, int copies, boolean pick) {
        return new ImmutableStockBook(isbn, "Title " + isbn, "Author", 10f, copies, 0, 0, 0, pick);
    }

    private static Set<BookCopy> copies(Set<Integer> isbns, int count) {
        Set<BookCopy> result = new HashSet<>();
        for (int isbn : isbns) result.add(new BookCopy(isbn, count));
        return result;
    }

    private void addBooks(Set<Integer> isbns, int count, boolean pick) throws BookStoreException {
        Set<StockBook> books = new HashSet<>();
        for (int isbn : isbns) books.add(book(isbn, count, pick));
        stock.addBooks(books);
    }

    private static Map<Integer, Integer> expectedStock(Set<Integer> isbns, int count) {
        Map<Integer, Integer> result = new HashMap<>();
        for (int isbn : isbns) result.put(isbn, count);
        return result;
    }

    private Map<Integer, Integer> snapshot() throws BookStoreException {
        Map<Integer, Integer> result = new HashMap<>();
        for (StockBook book : stock.getBooks()) {
            assertNull("Duplicate ISBN in snapshot", result.put(book.getISBN(), book.getNumCopies()));
        }
        return result;
    }

    // Futures propagate worker failures. Daemon threads let JUnit exit even if a lock deadlocks.
    private void runWorkers(List<Callable<Void>> tasks) throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(tasks.size(), task -> {
            Thread thread = new Thread(task);
            thread.setDaemon(true);
            return thread;
        });
        try {
            ExecutorCompletionService<Void> completed = new ExecutorCompletionService<>(executor);
            for (Callable<Void> task : tasks) {
                completed.submit(task);
            }
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            for (int i = 0; i < tasks.size(); i++) {
                Future<Void> worker = completed.poll(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
                assertNotNull("Workers did not finish", worker);
                worker.get();
            }
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void concurrentPurchasesAndRestocksPreserveCounts() throws Exception {
        addBooks(ISBNS, INITIAL, false);
        Set<BookCopy> batch = copies(ISBNS, 1);
        CyclicBarrier start = new CyclicBarrier(2);
        runWorkers(Arrays.asList(() -> {
            start.await();
            for (int i = 0; i < ITERATIONS; i++) {
                store.buyBooks(batch);
            }
            return null;
        }, () -> {
            start.await();
            for (int i = 0; i < ITERATIONS; i++) {
                stock.addCopies(batch);
            }
            return null;
        }));
        assertEquals(expectedStock(ISBNS, INITIAL), snapshot());
    }

    @Test
    public void stockReadsSeeWholePurchaseOrRestock() throws Exception {
        addBooks(ISBNS, INITIAL, false);
        Set<BookCopy> batch = copies(ISBNS, 2);
        Map<Integer, Integer> full = expectedStock(ISBNS, INITIAL);
        Map<Integer, Integer> reduced = expectedStock(ISBNS, INITIAL - 2);
        AtomicBoolean running = new AtomicBoolean(true);
        CountDownLatch firstCycle = new CountDownLatch(1);
        runWorkers(Arrays.asList(() -> {
            try {
                while (running.get() && !Thread.currentThread().isInterrupted()) {
                    store.buyBooks(batch);
                    stock.addCopies(batch);
                    firstCycle.countDown();
                }
            } finally {
                firstCycle.countDown();
            }
            return null;
        }, () -> {
            try {
                firstCycle.await();
                for (int i = 0; i < READS; i++) {
                    Map<Integer, Integer> actual = snapshot();
                    assertTrue("Partial stock snapshot: " + actual, actual.equals(full) || actual.equals(reduced));
                }
            } finally {
                running.set(false);
            }
            return null;
        }));
    }

    @Test
    public void onlyOneBuyerGetsTheLastCopy() throws Exception {
        Set<Integer> isbns = new HashSet<>();
        for (int i = 0; i < ROUNDS; i++) isbns.add(2000 + i);
        addBooks(isbns, 1, false);
        CyclicBarrier start = new CyclicBarrier(BUYERS);
        AtomicIntegerArray successes = new AtomicIntegerArray(ROUNDS);
        List<Callable<Void>> buyers = new ArrayList<>();
        for (int buyer = 0; buyer < BUYERS; buyer++) {
            buyers.add(() -> {
                for (int i = 0; i < ROUNDS; i++) {
                    start.await(10, TimeUnit.SECONDS);
                    try {
                        store.buyBooks(Collections.singleton(new BookCopy(2000 + i, 1)));
                        successes.incrementAndGet(i);
                    } catch (BookStoreException e) {
                        assertEquals(BookStoreConstants.BOOK + BookStoreConstants.NOT_AVAILABLE, e.getMessage());
                    }
                }
                return null;
            });
        }
        runWorkers(buyers);
        for (int i = 0; i < ROUNDS; i++) assertEquals("Round " + i, 1, successes.get(i));
        assertEquals(expectedStock(isbns, 0), snapshot());
    }

    @Test
    public void editorPicksSeeWholeInsertedOrRemovedBatch() throws Exception {
        Set<Integer> batchISBNs = new HashSet<>(Arrays.asList(3001, 3002, 3003));
        Set<Integer> stable = Collections.singleton(3000);
        addBooks(stable, 1, true);
        addBooks(Collections.singleton(3004), 1, false);
        Set<Integer> withBatch = new HashSet<>(stable);
        withBatch.addAll(batchISBNs);
        AtomicBoolean running = new AtomicBoolean(true);
        CountDownLatch firstCycle = new CountDownLatch(1);
        runWorkers(Arrays.asList(() -> {
            try {
                while (running.get() && !Thread.currentThread().isInterrupted()) {
                    addBooks(batchISBNs, 1, true);
                    stock.removeBooks(batchISBNs);
                    firstCycle.countDown();
                }
            } finally {
                firstCycle.countDown();
            }
            return null;
        }, () -> {
            try {
                firstCycle.await();
                for (int i = 0; i < READS; i++) {
                    List<Book> picks = store.getEditorPicks(withBatch.size());
                    Set<Integer> actual = new HashSet<>();
                    for (Book pick : picks) assertTrue("Duplicate pick", actual.add(pick.getISBN()));
                    assertTrue("Partial editor picks: " + actual, actual.equals(stable) || actual.equals(withBatch));
                }
            } finally {
                running.set(false);
            }
            return null;
        }));
    }
}
