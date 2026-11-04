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


# asyncio.run(main())	Cách chuẩn để khởi động: tạo event loop, chạy main, rồi đóng loop
# asyncio.gather(...)	Chạy nhiều việc, chờ tất cả xong, trả kết quả theo thứ tự đưa vào
# asyncio.TaskGroup	    Nhóm task có quản lý chặt (3.11+). Một task lỗi thì các task còn lại bị hủy
# asyncio.as_completed(...)	Cho kết quả theo thứ tự ai xong trước
# asyncio.Runner	Giữ một event loop để chạy nhiều lần, thay vì mở/đóng mỗi lần (3.11+)
# new_event_loop()	Tự tạo và tự quản lý event loop