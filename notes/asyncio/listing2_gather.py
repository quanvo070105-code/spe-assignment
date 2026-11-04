import asyncio


async def operation(event_id, delay):
    
    await asyncio.sleep(delay)
    return f"Event {event_id} processed after {delay} seconds"
   

# 2a. Define the main coroutine to orchestrate execution:
async def main():
   # asyncio.gather runs multiple coroutines concurrently
   # in a default TaskGroup
   results = await asyncio.gather(
       operation(1, 2),
       operation(2, 3),
   )
   print(results)

if __name__ == "__main__":
    asyncio.run(main())