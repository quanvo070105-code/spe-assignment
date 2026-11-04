import asyncio

async def operation(event_id, delay):
    await asyncio.sleep(delay)
    return f"Event {event_id} processed after {delay} seconds"

async def main():
    async with asyncio.TaskGroup() as tg:
        task1 = tg.create_task(operation(1, 2))
        task2 = tg.create_task(operation(2, 3))
        
        for routine in asyncio.as_completed([task1, task2]):
            result = await routine
            print(result)
            
if __name__ == "__main__":
    asyncio.run(main())