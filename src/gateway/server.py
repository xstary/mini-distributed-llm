import asyncio
import time
from fastapi import FastAPI, HTTPException

app = FastAPI()

REQUEST_QUEUE = asyncio.Queue(maxsize=10)
NUM_WORKERS = 4


class RequestItem:
    def __init__(self, payload):
        self.payload = payload
        self.arrival_time = time.time()
        self.future = asyncio.get_event_loop().create_future()


async def fake_inference(payload):
    # simulate model compute
    await asyncio.sleep(2)
    return {"response": f"Processed: {payload}"}


async def worker(worker_id: int):
    while True:
        request_item = await REQUEST_QUEUE.get()
        start_time = time.time()

        queue_wait = start_time - request_item.arrival_time
        print(f"[Worker {worker_id}] Queue wait: {queue_wait:.3f}s")

        try:
            result = await fake_inference(request_item.payload)
            request_item.future.set_result(result)
        except Exception as e:
            request_item.future.set_exception(e)

        REQUEST_QUEUE.task_done()


@app.on_event("startup")
async def startup_event():
    for i in range(NUM_WORKERS):
        asyncio.create_task(worker(i))


@app.post("/generate")
async def generate(payload: dict):
    if REQUEST_QUEUE.full():
        raise HTTPException(status_code=429, detail="Server overloaded")

    request_item = RequestItem(payload)
    await REQUEST_QUEUE.put(request_item)

    result = await request_item.future
    total_latency = time.time() - request_item.arrival_time

    print(f"Total latency: {total_latency:.3f}s")

    return result