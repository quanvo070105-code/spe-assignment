import asyncio

async def fetch_data(event_id):
    
    await asyncio.sleep(1)
    return f"Data for event {event_id} fetched"

async def main():
    
    async with asyncio.TaskGroup() as tg:
        task1 = tg.create_task(fetch_data(1))
        task2 = tg.create_task(fetch_data(2))
        
    print(task1.result(), task2.result())

if __name__ == "__main__":
    with asyncio.Runner() as runner:
        runner.run(main())