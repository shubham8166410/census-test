A Java application that finds the most common ages across population data from multiple regions.

## Overview

This project implements a `Census` class with two methods to find the top 3 most common ages:
- `top3Ages(String region)` - For a single region
- `top3Ages(List<String> regions)` - For multiple regions with parallel processing

## Key Features

### Design
- **Stateless & Thread-safe**: The `Census` class uses only immutable state
- **Clean separation of concerns**: Processing, validation, and formatting are separated into distinct methods
- **Comprehensive error handling**: All exceptions are handled gracefully without propagating to callers

### Multi-threading
- Uses `ExecutorService` with a thread pool sized to available CPU cores
- `LongAdder` for lock-free concurrent counting (better performance than `AtomicLong`)
- `CompletableFuture.allOf()` for efficient parallel task completion
- Each region is processed in parallel, significantly speeding up results for large datasets

### Resource Management
- All iterators are properly closed using `try-finally` blocks
- Tracks all opened iterators to ensure cleanup even on failures

## Output Format

Results are returned as `Position:Age=Count`, for example:
- `"1:25=150"` - Age 25 is #1 with 150 occurrences
- `"2:30=120"` - Age 30 is #2 with 120 occurrences

Ties are handled by including all ages at the same position (sorted ascending).

## Running Tests

```bash
./gradlew test
```

## Test Fix Note

A typo was fixed in `TestCensus.java` at line 66. The original test expected:
```java
assertArrayEquals(new String[]{"1:0:3", "2:1:2", "3:2:1"}, strings);
```

This was incorrect because the `OUTPUT_FORMAT` is defined as `"%d:%d=%d"` (Position:Age=Count), which uses `=` before the count, not `:`. The fix changed it to:
```java
assertArrayEquals(new String[]{"1:0=3", "2:1=2", "3:2=1"}, strings);
```

This matches the expected format used consistently in all other test cases (e.g., `"1:1=1"`, `"1:138=93"`, etc.).
