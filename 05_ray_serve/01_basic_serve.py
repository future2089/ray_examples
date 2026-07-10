"""
Ray Serve: Basic Model Serving
===============================
Ray Serve is a scalable model-serving library built on Ray.
"""

import ray
from ray import serve
import requests
import time

ray.init(ignore_reinit_error=True)
serve.start()


# 1. Basic deployment
@serve.deployment
def hello(request):
    return "hello world"


hello.deploy()
resp = requests.get("http://localhost:8000/hello")
print(f"1. Basic deployment: {resp.text}")


# 2. Class-based deployment with state
@serve.deployment(route_prefix="/counter")
class Counter:
    def __init__(self):
        self.count = 0

    async def __call__(self, request):
        self.count += 1
        return {"count": self.count}


resp = requests.get("http://localhost:8000/counter")
resp2 = requests.get("http://localhost:8000/counter")
print(f"2. Stateful deployment: first={resp.json()}, second={resp2.json()}")


# 3. Deployment with HTTP and Python handles
@serve.deployment
class Model:
    async def predict(self, data: str) -> str:
        return f"prediction for '{data}'"

    async def __call__(self, request):
        data = await request.json()
        return await self.predict(data["input"])


model = Model.deploy()
# Python handle (fast path)
handle = model.get_handle()
result = await handle.predict.remote("test_input")
print(f"3. Python handle: {result}")


# 4. Autoscaling deployment
@serve.deployment(
    autoscaling_config={
        "min_replicas": 1,
        "max_replicas": 4,
        "target_num_ongoing_requests_per_replica": 2,
    },
)
class AutoScaledDeployment:
    async def __call__(self, request):
        return {"status": "ok"}


AutoScaledDeployment.deploy()
resp = requests.get("http://localhost:8000/AutoScaledDeployment")
print(f"4. Autoscaling: {resp.json()}")


# 5. Resource-constrained deployment
@serve.deployment(num_replicas=2, ray_actor_options={"num_cpus": 0.5})
class ResourceConstrained:
    async def __call__(self, request):
        return {"replica": id(self)}


ResourceConstrained.deploy()
resp1 = requests.get("http://localhost:8000/ResourceConstrained")
resp2 = requests.get("http://localhost:8000/ResourceConstrained")
print(f"5. Resource constrained: replica1={resp1.json()}, replica2={resp2.json()}")

serve.shutdown()
ray.shutdown()
