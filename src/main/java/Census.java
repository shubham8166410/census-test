import java.io.Closeable;
import java.io.IOException;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Census calculator that finds the most common ages across regions.
 * This class is stateless and thread-safe.
 *
 * <p>Design principles:
 * <ul>
 *   <li>Immutable state - only final fields</li>
 *   <li>Thread-safe operations using concurrent collections</li>
 *   <li>Proper resource management with try-finally blocks</li>
 *   <li>Graceful exception handling without propagating errors</li>
 * </ul>
 */
public class Census {

    /** Number of top ages to return */
    private static final int TOP_N = 3;

    /** Number of cores available for parallel processing */
    private static final int CORES = Runtime.getRuntime().availableProcessors();

    /** Output format: Position:Age=Count */
    public static final String OUTPUT_FORMAT = "%d:%d=%d";

    /** Factory for creating iterators for each region */
    private final Function<String, AgeInputIterator> iteratorFactory;

    /**
     * Creates a new Census calculator.
     *
     * @param iteratorFactory factory function that creates an iterator for a given region name
     * @throws NullPointerException if iteratorFactory is null
     */
    public Census(Function<String, AgeInputIterator> iteratorFactory) {
        this.iteratorFactory = Objects.requireNonNull(iteratorFactory, "iteratorFactory cannot be null");
    }

    /**
     * Finds the top 3 most common ages for a single region.
     *
     * @param region the region name to query
     * @return array of strings in format "Position:Age=Count", empty array if no valid data
     */
    public String[] top3Ages(String region) {
        Map<Integer, Long> ageCounts = new HashMap<>();
        AgeInputIterator iterator = null;

        try {
            iterator = iteratorFactory.apply(region);
            processIterator(iterator, ageCounts);
        } catch (RuntimeException e) {
        } finally {
            closeQuietly(iterator);
        }

        return formatTopAges(ageCounts);
    }

    /**
     * Finds the top 3 most common ages across multiple regions using parallel processing.
     *
     * <p>This method leverages all available CPU cores for maximum throughput.
     * Each region is processed in a separate thread, with results aggregated
     * using thread-safe concurrent data structures.
     *
     * @param regionNames list of region names to query
     * @return array of strings in format "Position:Age=Count", empty array if no valid data
     */
    public String[] top3Ages(List<String> regionNames) {
        if (regionNames == null || regionNames.isEmpty()) {
            return new String[0];
        }

        ConcurrentMap<Integer, LongAdder> ageCounts = new ConcurrentHashMap<>();

        List<AgeInputIterator> openIterators = Collections.synchronizedList(new ArrayList<>());

        ExecutorService executor = Executors.newFixedThreadPool(
            Math.min(CORES, regionNames.size()) 
        );

        try {
            List<CompletableFuture<Void>> futures = regionNames.stream()
                .map(region -> CompletableFuture.runAsync(
                    () -> processRegion(region, ageCounts, openIterators),
                    executor
                ))
                .collect(Collectors.toList());

            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                .exceptionally(ex -> null)
                .join();

        } finally {
            executor.shutdown();

            closeAllIterators(openIterators);
        }

        Map<Integer, Long> finalCounts = ageCounts.entrySet().stream()
            .collect(Collectors.toMap(
                Map.Entry::getKey,
                e -> e.getValue().sum()
            ));

        return formatTopAges(finalCounts);
    }

    /**
     * Processes a single region, counting ages into the shared concurrent map.
     *
     * @param region the region to process
     * @param ageCounts shared concurrent map for age counting
     * @param openIterators list to track opened iterators for cleanup
     */
    private void processRegion(String region,
                               ConcurrentMap<Integer, LongAdder> ageCounts,
                               List<AgeInputIterator> openIterators) {
        AgeInputIterator iterator = null;
        try {
            iterator = iteratorFactory.apply(region);

            openIterators.add(iterator);

            while (iterator.hasNext()) {
                try {
                    Integer age = iterator.next();
                    if (isValidAge(age)) {
                        ageCounts.computeIfAbsent(age, k -> new LongAdder()).increment();
                    }
                } catch (RuntimeException e) {
                    // Continue processing remaining items even if one fails
                }
            }
        } catch (RuntimeException e) {
            // Gracefully handle iterator creation or hasNext failures
        } finally {
            closeQuietly(iterator);
        }
    }

    /**
     * Processes an iterator, counting ages into the provided map.
     * Used for single-region processing.
     *
     * @param iterator the iterator to process
     * @param ageCounts map to accumulate age counts
     */
    private void processIterator(AgeInputIterator iterator, Map<Integer, Long> ageCounts) {
        while (iterator.hasNext()) {
            try {
                Integer age = iterator.next();
                if (isValidAge(age)) {
                    ageCounts.merge(age, 1L, Long::sum);
                }
            } catch (RuntimeException e) {
            }
        }
    }

    /**
     * Validates an age value.
     *
     * @param age the age to validate
     * @return true if age is non-null and non-negative
     */
    private boolean isValidAge(Integer age) {
        return age != null && age >= 0;
    }

    /**
     * Formats the top N ages from the count map.
     *
     * <p>Handles ties by including all ages with the same count at the same position,
     * except for the last position where only the first (smallest) age is included.
     * Ages within the same position are sorted in ascending order.
     *
     * @param ageCounts map of age to count
     * @return formatted array of results
     */
    private String[] formatTopAges(Map<Integer, Long> ageCounts) {
        if (ageCounts.isEmpty()) {
            return new String[0];
        }

        NavigableMap<Long, List<Integer>> countToAges = new TreeMap<>(Collections.reverseOrder());
        ageCounts.forEach((age, count) ->
            countToAges.computeIfAbsent(count, k -> new ArrayList<>()).add(age)
        );

        countToAges.values().forEach(Collections::sort);

        List<String> result = new ArrayList<>();
        int position = 1;
        int positionsProcessed = 0;

        for (Map.Entry<Long, List<Integer>> entry : countToAges.entrySet()) {
            if (positionsProcessed >= TOP_N) {
                break;
            }

            Long count = entry.getKey();
            List<Integer> ages = entry.getValue();
            boolean isLastPosition = (positionsProcessed == TOP_N - 1);

            for (Integer age : ages) {
                result.add(String.format(OUTPUT_FORMAT, position, age, count));
                if (isLastPosition) {
                    break;
                }
            }

            position++;
            positionsProcessed++;
        }

        return result.toArray(new String[0]);
    }

    /**
     * Closes all iterators in the list, ignoring any exceptions.
     *
     * @param iterators list of iterators to close
     */
    private void closeAllIterators(List<AgeInputIterator> iterators) {
        synchronized (iterators) {
            for (AgeInputIterator iterator : iterators) {
                closeQuietly(iterator);
            }
        }
    }

    /**
     * Closes a closeable resource quietly, suppressing any IOException.
     *
     * @param closeable the resource to close, may be null
     */
    private void closeQuietly(Closeable closeable) {
        if (closeable != null) {
            try {
                closeable.close();
            } catch (IOException e) {
            }
        }
    }

    /**
     * Iterator interface for age data from a region.
     * Implementations should return ages on each call to {@link #next()}.
     * Resources opened during instantiation should be released in {@link #close()}.
     */
    public interface AgeInputIterator extends Iterator<Integer>, Closeable {
    }
}
