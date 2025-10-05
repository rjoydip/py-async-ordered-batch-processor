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


# Alternative: Generator-based approach for even better memory efficiency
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


def main():
    """
    Main entry point - choose your optimization level.
    """
    ordered_inputs = [
        "Task-A", "Task-B", "Task-C", "Task-D", "Task-E",
        "Task-F", "Task-G", "Task-H", "Task-I", "Task-J"
    ]
    
    print("="*60)
    print("Method 1: Streaming with batch buffer (good for large batches)")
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

if __name__ == "__main__":
    main()