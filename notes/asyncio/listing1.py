import asyncio

async def process_event(event_id):
   await asyncio.sleep(0.1)
   # Simulate asynchronous I/O
   return f"Event {event_id} processed"

async def main():
   results = await asyncio.gather(
    process_event(1),
    process_event(2),
    process_event(3)
    )

   print(results)

if __name__ == "__main__":
   asyncio.run(main())
