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
    
    # Simulate some processing (e.g., multiply by 2 and add index)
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