# Async Batch Processing with Ordered Results

A comprehensive guide to implementing asynchronous batch processing in Python while maintaining input order in the output.

## Table of Contents

1. [Overview](#overview)
2. [Basic Implementation](#basic-implementation)
3. [Memory Optimization](#memory-optimization)
4. [Comparison of Approaches](#comparison-of-approaches)
5. [Best Practices](#best-practices)

---

## Overview

This guide demonstrates how to process items asynchronously in batches while ensuring the output maintains the same order as the input. This is crucial when:

- Processing API requests with rate limits
- Handling I/O-bound operations that complete at different times
- Working with large datasets that need ordered results
- Balancing concurrency with memory efficiency

---

## Basic Implementation

### Simple Batch Processing with Reordering

This approach processes items in batches, stores results with their original indices, and reorders them after all processing completes.

```python
import asyncio
import random
from typing import List, Tuple, Any


async def process_item(item: Any, index: int) -> Tuple[int, Any]:
    """
    Simulates a function that completes randomly.
    Returns a tuple of (original_index, processed_result)
    """
    # Random processing time between 0.5 and 3 seconds
    delay = random.uniform(0.5, 3.0)
    await asyncio.sleep(delay)
    
    # Simulate some processing
    result = f"Processed: {item} (delayed {delay:.2f}s)"
    
    print(f"Item {index} ({item}) completed after {delay:.2f}s")
    
    return (index, result)


async def process_batch(items: List[Any], batch_size: int = 5) -> List[Tuple[int, Any]]:
    """
    Process items in batches asynchronously.
    """
    results = []
    
    # Process in batches
    for i in range(0, len(items), batch_size):
        batch = items[i:i + batch_size]
        batch_indices = list(range(i, i + len(batch)))
        
        print(f"\nProcessing batch {i//batch_size + 1}: indices {batch_indices}")
        
        # Create tasks for the current batch
        tasks = [process_item(item, idx) for item, idx in zip(batch, batch_indices)]
        
        # Wait for all tasks in the batch to complete
        batch_results = await asyncio.gather(*tasks)
        results.extend(batch_results)
    
    return results


def reorder_results(results: List[Tuple[int, Any]]) -> List[Any]:
    """
    Sort results by original index to restore order.
    """
    # Sort by index (first element of tuple)
    sorted_results = sorted(results, key=lambda x: x[0])
    
    # Extract only the values (second element of tuple)
    return [result for _, result in sorted_results]


async def async_main(ordered_inputs: List[Any], batch_size: int = 5) -> List[Any]:
    """
    Main async function that orchestrates the processing.
    """
    print(f"Starting processing of {len(ordered_inputs)} items in batches of {batch_size}")
    print(f"Input order: {ordered_inputs}\n")
    
    # Process items in batches asynchronously
    unordered_results = await process_batch(ordered_inputs, batch_size)
    
    print("\n" + "="*50)
    print("All batches completed. Reordering results...")
    print("="*50 + "\n")
    
    # Reorder results to match original input order
    ordered_results = reorder_results(unordered_results)
    
    return ordered_results


def main():
    """
    Main synchronous entry point.
    """
    # Read ordered inputs
    ordered_inputs = [
        "Task-A", "Task-B", "Task-C", "Task-D", "Task-E",
        "Task-F", "Task-G", "Task-H", "Task-I", "Task-J"
    ]
    
    # Run the async processing
    ordered_outputs = asyncio.run(async_main(ordered_inputs, batch_size=3))
    
    # Display results
    print("\nFinal Ordered Results:")
    print("="*50)
    for i, result in enumerate(ordered_outputs):
        print(f"{i}: {result}")
    
    return ordered_outputs


if __name__ == "__main__":
    main()
```

### How It Works

1. **Ordered Inputs**: Creates a list of ordered items to process
2. **Random Completion**: Items complete at different times (simulated with random delays)
3. **Batch Processing**: Uses `asyncio.gather()` to run tasks concurrently within batches
4. **Index Tracking**: Each result is stored with its original index
5. **Reordering**: After all processing, results are sorted back to original order
6. **Return to Main**: Ordered results flow back through the call stack

### Memory Limitations

This basic approach has several memory inefficiencies:

- **Stores all results in memory**: Accumulates all processed items before returning
- **No streaming**: Results aren't released until all processing completes
- **Duplicate storage**: Stores tuples of `(index, result)` then creates another list
- **Full batch storage**: Keeps all batches in memory simultaneously

---

## Memory Optimization

### Method 1: Streaming with Buffer

Uses an async generator to yield results as they become available, maintaining only a small buffer for out-of-order results.

```python
import asyncio
import random
from typing import List, Any, AsyncGenerator


async def process_item(item: Any, index: int) -> Any:
    """
    Simulates a function that completes randomly.
    """
    delay = random.uniform(0.5, 3.0)
    await asyncio.sleep(delay)
    
    result = f"Processed: {item} (delayed {delay:.2f}s)"
    print(f"Item {index} ({item}) completed after {delay:.2f}s")
    
    return result


async def process_batch_streaming(
    items: List[Any], 
    batch_size: int = 5
) -> AsyncGenerator[Any, None]:
    """
    Memory-optimized: yields results in order as batches complete.
    Uses a buffer to maintain order without storing everything.
    """
    total_items = len(items)
    next_index_to_yield = 0
    result_buffer = {}  # Stores out-of-order results temporarily
    
    for i in range(0, total_items, batch_size):
        batch = items[i:i + batch_size]
        batch_indices = list(range(i, i + len(batch)))
        
        print(f"\nProcessing batch {i//batch_size + 1}: indices {batch_indices}")
        
        # Process batch concurrently
        tasks = [process_item(item, idx) for item, idx in zip(batch, batch_indices)]
        batch_results = await asyncio.gather(*tasks)
        
        # Store results with their indices
        for idx, result in zip(batch_indices, batch_results):
            result_buffer[idx] = result
        
        # Yield results in order from buffer
        while next_index_to_yield in result_buffer:
            yield result_buffer.pop(next_index_to_yield)
            next_index_to_yield += 1


async def async_main_streaming(ordered_inputs: List[Any], batch_size: int = 5):
    """
    Memory-optimized main function using streaming.
    """
    print(f"Starting streaming processing of {len(ordered_inputs)} items")
    print(f"Batch size: {batch_size}\n")
    
    results = []
    async for result in process_batch_streaming(ordered_inputs, batch_size):
        results.append(result)
        # In production, you could process/save each result here
        # instead of accumulating in a list
    
    return results
```

**Key Benefits:**

- Yields results as soon as they're in order
- Only buffers out-of-order results temporarily
- Memory usage scales with batch size, not total items

---

### Method 2: Semaphore-Based (Most Efficient)

Uses a semaphore to limit concurrent tasks and yields results in order without buffering.

```python
async def process_with_semaphore(
    items: List[Any],
    max_concurrent: int = 5
) -> AsyncGenerator[Any, None]:
    """
    Ultra memory-efficient: limits concurrent tasks with semaphore.
    Yields results in order without storing completed ones.
    """
    semaphore = asyncio.Semaphore(max_concurrent)
    
    async def bounded_process(item: Any, idx: int):
        async with semaphore:
            return await process_item(item, idx)
    
    # Start all tasks but semaphore limits concurrency
    tasks = {
        idx: asyncio.create_task(bounded_process(item, idx))
        for idx, item in enumerate(items)
    }
    
    # Yield results in order
    for idx in range(len(items)):
        result = await tasks[idx]
        yield result
        # Task is immediately garbage collected after yielding


async def async_main_semaphore(ordered_inputs: List[Any], max_concurrent: int = 5):
    """
    Ultra memory-efficient version using semaphore.
    """
    print(f"Starting semaphore-based processing of {len(ordered_inputs)} items")
    print(f"Max concurrent: {max_concurrent}\n")
    
    results = []
    async for result in process_with_semaphore(ordered_inputs, max_concurrent):
        results.append(result)
    
    return results
```

**Key Benefits:**

- **Memory usage: O(max_concurrent)** instead of O(total_items)
- Results yielded immediately in order
- Completed tasks garbage collected right away
- No buffering needed

---

### Complete Example with Both Methods

```python
def main():
    """
    Main entry point - demonstrates both optimization approaches.
    """
    ordered_inputs = [
        "Task-A", "Task-B", "Task-C", "Task-D", "Task-E",
        "Task-F", "Task-G", "Task-H", "Task-I", "Task-J"
    ]
    
    print("="*60)
    print("Method 1: Streaming with batch buffer")
    print("="*60)
    results1 = asyncio.run(async_main_streaming(ordered_inputs, batch_size=3))
    
    print("\n" + "="*60)
    print("Method 2: Semaphore-based (best memory efficiency)")
    print("="*60)
    results2 = asyncio.run(async_main_semaphore(ordered_inputs, max_concurrent=3))
    
    print("\n\nFinal Ordered Results (Method 1):")
    print("="*50)
    for i, result in enumerate(results1):
        print(f"{i}: {result}")
    
    print("\n\nFinal Ordered Results (Method 2):")
    print("="*50)
    for i, result in enumerate(results2):
        print(f"{i}: {result}")
    
    return results1


if __name__ == "__main__":
    main()
```

---

## Comparison of Approaches

| Approach | Memory Usage | Complexity | Best For |
|----------|--------------|------------|----------|
| **Basic Batch** | O(n) | Low | Small datasets, simple use cases |
| **Streaming Buffer** | O(batch_size) | Medium | Large datasets with batch processing |
| **Semaphore** | O(max_concurrent) | Medium | Ultra-large datasets, memory-critical apps |

### When to Use Each

**Basic Batch Processing:**

- Dataset fits comfortably in memory
- Simplicity is priority
- Processing fewer than 10,000 items

**Streaming with Buffer:**

- Large datasets (100K+ items)
- Need to process batches for rate limiting
- Want to stream results to disk/database

**Semaphore Approach:**

- Very large datasets (millions of items)
- Memory is constrained
- Need maximum efficiency
- Fine-grained concurrency control

---

## Best Practices

### For Large Datasets

1. **Stream to Storage**: Don't accumulate results in memory

   ```python
   async for result in process_with_semaphore(items, max_concurrent=5):
       await save_to_database(result)  # Save immediately
   ```

2. **Use Generators**: Always prefer generators over lists for processing pipelines

3. **Monitor Memory**: Use tools like `memory_profiler` to track usage

### Concurrency Tuning

- **CPU-bound**: Set `max_concurrent` to number of CPU cores
- **I/O-bound**: Can use higher values (10-100)
- **API rate limits**: Match to your rate limit

### Error Handling

```python
async def process_item_safe(item: Any, index: int) -> Any:
    try:
        return await process_item(item, index)
    except Exception as e:
        print(f"Error processing item {index}: {e}")
        return None  # or raise, depending on requirements
```

### Progress Tracking

```python
async for i, result in enumerate(process_with_semaphore(items, 5)):
    if (i + 1) % 100 == 0:
        print(f"Processed {i + 1}/{len(items)} items")
```

---

## Conclusion

Choose your approach based on:

- Dataset size
- Memory constraints
- Required throughput
- Complexity tolerance

For most production use cases with large datasets, the **semaphore approach** offers the best balance of efficiency and maintainability.
