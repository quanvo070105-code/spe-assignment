import asyncio
# 1. Producer function (acts as the promise manager)
async def async_worker(future_obj: asyncio.Future):
    future_obj.set_result("Worker output")

# 2. Consumer function (awaits the future)
async def main():
    # Create an empty Future object (the empty container/promise)
    # The event loop must be running; otherwise, an error will occur.
    loop = asyncio.get_running_loop()
    my_future = loop.create_future()

    # Schedule the worker in the background and pass it the future.
    asyncio.create_task(async_worker(my_future))

    # ’await’ pauses execution until ‘my_future.set_result()‘ is called
    result = await my_future
    
    print(result)  # Output: Worker output
    
    

if __name__ == "__main__":
    asyncio.run(main())
