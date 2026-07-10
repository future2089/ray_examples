"""
Ray Serve: Deployment Graph (Pipeline)
=======================================
Compose multiple deployments into an inference pipeline DAG.
"""

import ray
from ray import serve
from ray.serve.dag import InputNode
import requests

ray.init(ignore_reinit_error=True)
serve.start()


# 1. Simple pipeline: preprocessing -> model -> postprocessing
@serve.deployment
class Preprocessor:
    async def predict(self, data: dict) -> dict:
        data["processed"] = data["input"].upper()
        return data


@serve.deployment
class InferenceModel:
    async def predict(self, data: dict) -> dict:
        data["prediction"] = f"result_for_{data['processed']}"
        return data


@serve.deployment
class Postprocessor:
    async def predict(self, data: dict) -> dict:
        return {"output": data["prediction"], "status": "ok"}


# Build the deployment graph
with InputNode() as input_data:
    preprocessed = Preprocessor.predict(input_data)
    predicted = InferenceModel.predict(preprocessed)
    output = Postprocessor.predict(predicted)

dag = output.deploy()
resp = requests.post(
    "http://localhost:8000/",
    json={"input": "hello ray serve"},
)
print(f"1. Pipeline DAG: {resp.json()}")


# 2. Blueprint pattern with user-configurable deployments
@serve.deployment
class Router:
    def __init__(self, model_a_handle, model_b_handle):
        self.model_a = model_a_handle
        self.model_b = model_b_handle

    async def route(self, model: str, data: str) -> str:
        if model == "A":
            return await self.model_a.handle.remote(data)
        return await self.model_b.handle.remote(data)


@serve.deployment
class ModelA:
    async def handle(self, data: str) -> str:
        return f"ModelA({data})"


@serve.deployment
class ModelB:
    async def handle(self, data: str) -> str:
        return f"ModelB({data})"


ModelA.deploy()
ModelB.deploy()
Router.deploy()

print("2. Multi-model serving: use router to dispatch between models")


# 3. Traffic splitting between two models
@serve.deployment(route_prefix="/traffic_split")
class TrafficSplit:
    def __init__(self):
        self.model_a = ModelA.get_handle()
        self.model_b = ModelB.get_handle()

    async def __call__(self, request):
        data = (await request.body()).decode()
        result_a = await self.model_a.handle.remote(data)
        result_b = await self.model_b.handle.remote(data)
        return {"model_a": result_a, "model_b": result_b}


TrafficSplit.deploy()
resp = requests.post(
    "http://localhost:8000/traffic_split",
    data="test_data",
)
print(f"3. Traffic split: {resp.json()}")

serve.shutdown()
ray.shutdown()
