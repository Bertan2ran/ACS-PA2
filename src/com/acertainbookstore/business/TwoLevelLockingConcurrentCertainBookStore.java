package com.acertainbookstore.business;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.Collectors;

import com.acertainbookstore.interfaces.BookStore;
import com.acertainbookstore.interfaces.StockManager;
import com.acertainbookstore.utils.BookStoreConstants;
import com.acertainbookstore.utils.BookStoreException;
import com.acertainbookstore.utils.BookStoreUtility;

/**
 * {@link TwoLevelLockingConcurrentCertainBookStore} implements the {@link BookStore} and
 * {@link StockManager} functionalities using two-level read-write locking.
 *
 * @see BookStore
 * @see StockManager
 */
public class TwoLevelLockingConcurrentCertainBookStore implements BookStore, StockManager {

	/** The mapping of books from ISBN to {@link BookStoreBook}. */
	private Map<Integer, BookStoreBook> bookMap = null;

	/** Top-level lock simulating intention locks (exclusive for structural inserts/deletes, shared otherwise). */
	private final ReentrantReadWriteLock catalogLock = new ReentrantReadWriteLock();

	/** Bottom-level per-ISBN read-write locks. */
	private final Map<Integer, ReentrantReadWriteLock> itemLocks = new ConcurrentHashMap<>();

	/**
	 * Instantiates a new {@link TwoLevelLockingConcurrentCertainBookStore}.
	 */
	public TwoLevelLockingConcurrentCertainBookStore() {
		bookMap = new HashMap<>();
	}

	private ReentrantReadWriteLock getItemLock(int isbn) {
		return itemLocks.computeIfAbsent(isbn, k -> new ReentrantReadWriteLock());
	}

	private void unlockAllRead(List<ReentrantReadWriteLock> locks) {
		for (int i = locks.size() - 1; i >= 0; i--) {
			locks.get(i).readLock().unlock();
		}
	}

	private void unlockAllWrite(List<ReentrantReadWriteLock> locks) {
		for (int i = locks.size() - 1; i >= 0; i--) {
			locks.get(i).writeLock().unlock();
		}
	}

	private void validate(StockBook book) throws BookStoreException {
		int isbn = book.getISBN();
		String bookTitle = book.getTitle();
		String bookAuthor = book.getAuthor();
		int noCopies = book.getNumCopies();
		float bookPrice = book.getPrice();

		if (BookStoreUtility.isInvalidISBN(isbn)) {
			throw new BookStoreException(BookStoreConstants.ISBN + isbn + BookStoreConstants.INVALID);
		}

		if (BookStoreUtility.isEmpty(bookTitle)) {
			throw new BookStoreException(BookStoreConstants.BOOK + book.toString() + BookStoreConstants.INVALID);
		}

		if (BookStoreUtility.isEmpty(bookAuthor)) {
			throw new BookStoreException(BookStoreConstants.BOOK + book.toString() + BookStoreConstants.INVALID);
		}

		if (BookStoreUtility.isInvalidNoCopies(noCopies)) {
			throw new BookStoreException(BookStoreConstants.BOOK + book.toString() + BookStoreConstants.INVALID);
		}

		if (bookPrice < 0.0) {
			throw new BookStoreException(BookStoreConstants.BOOK + book.toString() + BookStoreConstants.INVALID);
		}

		if (bookMap.containsKey(isbn)) {
			throw new BookStoreException(BookStoreConstants.ISBN + isbn + BookStoreConstants.DUPLICATED);
		}
	}

	private void validate(BookCopy bookCopy) throws BookStoreException {
		int isbn = bookCopy.getISBN();
		int numCopies = bookCopy.getNumCopies();

		validateISBNInStock(isbn);

		if (BookStoreUtility.isInvalidNoCopies(numCopies)) {
			throw new BookStoreException(BookStoreConstants.NUM_COPIES + numCopies + BookStoreConstants.INVALID);
		}
	}

	private void validate(BookEditorPick editorPickArg) throws BookStoreException {
		int isbn = editorPickArg.getISBN();
		validateISBNInStock(isbn);
	}

	private void validateISBNInStock(Integer ISBN) throws BookStoreException {
		if (BookStoreUtility.isInvalidISBN(ISBN)) {
			throw new BookStoreException(BookStoreConstants.ISBN + ISBN + BookStoreConstants.INVALID);
		}
		if (!bookMap.containsKey(ISBN)) {
			throw new BookStoreException(BookStoreConstants.ISBN + ISBN + BookStoreConstants.NOT_AVAILABLE);
		}
	}

	@Override
	public void addBooks(Set<StockBook> bookSet) throws BookStoreException {
		if (bookSet == null) {
			throw new BookStoreException(BookStoreConstants.NULL_INPUT);
		}

		catalogLock.writeLock().lock();
		try {
			Set<Integer> seenISBNs = new HashSet<>();
			for (StockBook book : bookSet) {
				if (book == null) {
					throw new BookStoreException(BookStoreConstants.NULL_INPUT);
				}
				validate(book);
				if (!seenISBNs.add(book.getISBN())) {
					throw new BookStoreException(BookStoreConstants.ISBN + book.getISBN() + BookStoreConstants.DUPLICATED);
				}
			}

			for (StockBook book : bookSet) {
				int isbn = book.getISBN();
				itemLocks.putIfAbsent(isbn, new ReentrantReadWriteLock());
				bookMap.put(isbn, new BookStoreBook(book));
			}
		} finally {
			catalogLock.writeLock().unlock();
		}
	}

	@Override
	public void addCopies(Set<BookCopy> bookCopiesSet) throws BookStoreException {
		if (bookCopiesSet == null) {
			throw new BookStoreException(BookStoreConstants.NULL_INPUT);
		}

		TreeSet<Integer> sortedISBNs = new TreeSet<>();
		for (BookCopy bookCopy : bookCopiesSet) {
			if (bookCopy == null) {
				throw new BookStoreException(BookStoreConstants.NULL_INPUT);
			}
			sortedISBNs.add(bookCopy.getISBN());
		}

		catalogLock.readLock().lock();
		List<ReentrantReadWriteLock> acquiredLocks = new ArrayList<>(sortedISBNs.size());
		try {
			for (int isbn : sortedISBNs) {
				validateISBNInStock(isbn);
				ReentrantReadWriteLock lock = getItemLock(isbn);
				lock.writeLock().lock();
				acquiredLocks.add(lock);
			}

			for (BookCopy bookCopy : bookCopiesSet) {
				validate(bookCopy);
			}

			for (BookCopy bookCopy : bookCopiesSet) {
				BookStoreBook book = bookMap.get(bookCopy.getISBN());
				book.addCopies(bookCopy.getNumCopies());
			}
		} finally {
			unlockAllWrite(acquiredLocks);
			catalogLock.readLock().unlock();
		}
	}

	@Override
	public List<StockBook> getBooks() {
		catalogLock.readLock().lock();
		List<ReentrantReadWriteLock> acquiredLocks = new ArrayList<>();
		try {
			TreeSet<Integer> sortedISBNs = new TreeSet<>(bookMap.keySet());
			List<StockBook> result = new ArrayList<>(sortedISBNs.size());

			for (int isbn : sortedISBNs) {
				ReentrantReadWriteLock lock = getItemLock(isbn);
				lock.readLock().lock();
				acquiredLocks.add(lock);
			}

			for (int isbn : sortedISBNs) {
				result.add(bookMap.get(isbn).immutableStockBook());
			}
			return result;
		} finally {
			unlockAllRead(acquiredLocks);
			catalogLock.readLock().unlock();
		}
	}

	@Override
	public void updateEditorPicks(Set<BookEditorPick> editorPicks) throws BookStoreException {
		if (editorPicks == null) {
			throw new BookStoreException(BookStoreConstants.NULL_INPUT);
		}

		TreeSet<Integer> sortedISBNs = new TreeSet<>();
		for (BookEditorPick pick : editorPicks) {
			if (pick == null) {
				throw new BookStoreException(BookStoreConstants.NULL_INPUT);
			}
			sortedISBNs.add(pick.getISBN());
		}

		catalogLock.readLock().lock();
		List<ReentrantReadWriteLock> acquiredLocks = new ArrayList<>(sortedISBNs.size());
		try {
			for (int isbn : sortedISBNs) {
				validateISBNInStock(isbn);
				ReentrantReadWriteLock lock = getItemLock(isbn);
				lock.writeLock().lock();
				acquiredLocks.add(lock);
			}

			for (BookEditorPick editorPickArg : editorPicks) {
				validate(editorPickArg);
			}

			for (BookEditorPick editorPickArg : editorPicks) {
				bookMap.get(editorPickArg.getISBN()).setEditorPick(editorPickArg.isEditorPick());
			}
		} finally {
			unlockAllWrite(acquiredLocks);
			catalogLock.readLock().unlock();
		}
	}

	@Override
	public void buyBooks(Set<BookCopy> bookCopiesToBuy) throws BookStoreException {
		if (bookCopiesToBuy == null) {
			throw new BookStoreException(BookStoreConstants.NULL_INPUT);
		}

		TreeSet<Integer> sortedISBNs = new TreeSet<>();
		for (BookCopy bookCopy : bookCopiesToBuy) {
			if (bookCopy == null) {
				throw new BookStoreException(BookStoreConstants.NULL_INPUT);
			}
			sortedISBNs.add(bookCopy.getISBN());
		}

		catalogLock.readLock().lock();
		List<ReentrantReadWriteLock> acquiredLocks = new ArrayList<>(sortedISBNs.size());
		try {
			for (int isbn : sortedISBNs) {
				validateISBNInStock(isbn);
				ReentrantReadWriteLock lock = getItemLock(isbn);
				lock.writeLock().lock();
				acquiredLocks.add(lock);
			}

			boolean saleMiss = false;
			Map<Integer, Integer> salesMisses = new HashMap<>();

			for (BookCopy bookCopyToBuy : bookCopiesToBuy) {
				int isbn = bookCopyToBuy.getISBN();
				validate(bookCopyToBuy);

				BookStoreBook book = bookMap.get(isbn);
				if (!book.areCopiesInStore(bookCopyToBuy.getNumCopies())) {
					salesMisses.put(isbn, bookCopyToBuy.getNumCopies() - book.getNumCopies());
					saleMiss = true;
				}
			}

			if (saleMiss) {
				for (Map.Entry<Integer, Integer> saleMissEntry : salesMisses.entrySet()) {
					BookStoreBook book = bookMap.get(saleMissEntry.getKey());
					book.addSaleMiss(saleMissEntry.getValue());
				}
				throw new BookStoreException(BookStoreConstants.BOOK + BookStoreConstants.NOT_AVAILABLE);
			}

			for (BookCopy bookCopyToBuy : bookCopiesToBuy) {
				BookStoreBook book = bookMap.get(bookCopyToBuy.getISBN());
				book.buyCopies(bookCopyToBuy.getNumCopies());
			}
		} finally {
			unlockAllWrite(acquiredLocks);
			catalogLock.readLock().unlock();
		}
	}

	@Override
	public List<StockBook> getBooksByISBN(Set<Integer> isbnSet) throws BookStoreException {
		if (isbnSet == null) {
			throw new BookStoreException(BookStoreConstants.NULL_INPUT);
		}

		TreeSet<Integer> sortedISBNs = new TreeSet<>();
		for (Integer isbn : isbnSet) {
			if (isbn == null) {
				throw new BookStoreException(BookStoreConstants.NULL_INPUT);
			}
			sortedISBNs.add(isbn);
		}

		catalogLock.readLock().lock();
		List<ReentrantReadWriteLock> acquiredLocks = new ArrayList<>(sortedISBNs.size());
		try {
			for (int isbn : sortedISBNs) {
				validateISBNInStock(isbn);
				ReentrantReadWriteLock lock = getItemLock(isbn);
				lock.readLock().lock();
				acquiredLocks.add(lock);
			}

			return isbnSet.stream()
					.map(isbn -> bookMap.get(isbn).immutableStockBook())
					.collect(Collectors.toList());
		} finally {
			unlockAllRead(acquiredLocks);
			catalogLock.readLock().unlock();
		}
	}

	@Override
	public List<Book> getBooks(Set<Integer> isbnSet) throws BookStoreException {
		if (isbnSet == null) {
			throw new BookStoreException(BookStoreConstants.NULL_INPUT);
		}

		TreeSet<Integer> sortedISBNs = new TreeSet<>();
		for (Integer isbn : isbnSet) {
			if (isbn == null) {
				throw new BookStoreException(BookStoreConstants.NULL_INPUT);
			}
			sortedISBNs.add(isbn);
		}

		catalogLock.readLock().lock();
		List<ReentrantReadWriteLock> acquiredLocks = new ArrayList<>(sortedISBNs.size());
		try {
			for (int isbn : sortedISBNs) {
				validateISBNInStock(isbn);
				ReentrantReadWriteLock lock = getItemLock(isbn);
				lock.readLock().lock();
				acquiredLocks.add(lock);
			}

			return isbnSet.stream()
					.map(isbn -> bookMap.get(isbn).immutableBook())
					.collect(Collectors.toList());
		} finally {
			unlockAllRead(acquiredLocks);
			catalogLock.readLock().unlock();
		}
	}

	@Override
	public List<Book> getEditorPicks(int numBooks) throws BookStoreException {
		if (numBooks < 0) {
			throw new BookStoreException("numBooks = " + numBooks + ", but it must be positive");
		}

		catalogLock.readLock().lock();
		List<ReentrantReadWriteLock> acquiredLocks = new ArrayList<>();
		try {
			TreeSet<Integer> sortedISBNs = new TreeSet<>(bookMap.keySet());
			for (int isbn : sortedISBNs) {
				ReentrantReadWriteLock lock = getItemLock(isbn);
				lock.readLock().lock();
				acquiredLocks.add(lock);
			}

			List<BookStoreBook> listAllEditorPicks = sortedISBNs.stream()
					.map(isbn -> bookMap.get(isbn))
					.filter(BookStoreBook::isEditorPick)
					.collect(Collectors.toList());

			Random rand = new Random();
			Set<Integer> tobePicked = new HashSet<>();
			int rangePicks = listAllEditorPicks.size();

			if (rangePicks <= numBooks) {
				for (int i = 0; i < listAllEditorPicks.size(); i++) {
					tobePicked.add(i);
				}
			} else {
				while (tobePicked.size() < numBooks) {
					tobePicked.add(rand.nextInt(rangePicks));
				}
			}

			return tobePicked.stream()
					.map(index -> listAllEditorPicks.get(index).immutableBook())
					.collect(Collectors.toList());
		} finally {
			unlockAllRead(acquiredLocks);
			catalogLock.readLock().unlock();
		}
	}

	@Override
	public List<Book> getTopRatedBooks(int numBooks) throws BookStoreException {
		throw new BookStoreException();
	}

	@Override
	public List<StockBook> getBooksInDemand() throws BookStoreException {
		throw new BookStoreException();
	}

	@Override
	public void rateBooks(Set<BookRating> bookRating) throws BookStoreException {
		throw new BookStoreException();
	}

	@Override
	public void removeAllBooks() throws BookStoreException {
		catalogLock.writeLock().lock();
		try {
			bookMap.clear();
			itemLocks.clear();
		} finally {
			catalogLock.writeLock().unlock();
		}
	}

	@Override
	public void removeBooks(Set<Integer> isbnSet) throws BookStoreException {
		if (isbnSet == null) {
			throw new BookStoreException(BookStoreConstants.NULL_INPUT);
		}

		catalogLock.writeLock().lock();
		try {
			for (Integer ISBN : isbnSet) {
				if (ISBN == null) {
					throw new BookStoreException(BookStoreConstants.NULL_INPUT);
				}
				if (BookStoreUtility.isInvalidISBN(ISBN)) {
					throw new BookStoreException(BookStoreConstants.ISBN + ISBN + BookStoreConstants.INVALID);
				}
				if (!bookMap.containsKey(ISBN)) {
					throw new BookStoreException(BookStoreConstants.ISBN + ISBN + BookStoreConstants.NOT_AVAILABLE);
				}
			}

			for (int isbn : isbnSet) {
				bookMap.remove(isbn);
				itemLocks.remove(isbn);
			}
		} finally {
			catalogLock.writeLock().unlock();
		}
	}
}