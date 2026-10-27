async def operation(...):
   # TODO: Implement the operation body.

# 2a. Define the main coroutine to orchestrate execution:
async def main(...):
   # asyncio.gather runs multiple coroutines concurrently
   # in a default TaskGroup
   results = await asyncio.gather(
       operation(),
       operation(),
   )

# 2b. Define the main coroutine for structured concurrency
async def main():
    async with asyncio.TaskGroup() as tg:
        task1 = tg.create_task(fetch_data(1))
        task2 = tg.create_task(fetch_data(2))

    # Execution pauses here until all tasks in the block have finished.
    print(task1.result(), task2.result())

# 3a. Entry point to run the asynchronous (default) event loop
if __name__ == "__main__":
    asyncio.run(main())

# 3a(bis). Entry point for running the asynchronous singleton and default event loop
if __name__ == "__main__":
    with asyncio.Runner() as runner:
        runner.run(main())

# 3b. Entry point for running the asynchronous custom event loop
if __name__ == "__main__":
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)


# 3c. Entry point for running the task group using First-Come, First-Served scheduling
if __name__ == "__main__":
   for routine in asyncio.as_completed(
       [main(),
       main(),
       main()]
   ):
       result = await routine
