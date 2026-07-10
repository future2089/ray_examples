"""
Ray Core: Actors
================
Actors are stateful workers. Decorate a Python class with @ray.remote
to create long-lived service-like entities in the cluster.
"""

import ray

ray.init(ignore_reinit_error=True)


# 1. Basic actor
@ray.remote
class Counter:
    def __init__(self):
        self.count = 0

    def increment(self):
        self.count += 1
        return self.count

    def get_count(self):
        return self.count


counter = Counter.remote()
print(f"1. Basic actor: {ray.get(counter.increment.remote())}")
print(f"   After 3 increments: {ray.get([counter.increment.remote() for _ in range(3)])}")
print(f"   Final count: {ray.get(counter.get_count.remote())}")


# 2. Actor with resource requirements
@ray.remote(num_cpus=2)
class HeavyActor:
    def __init__(self, name):
        self.name = name

    def compute(self, n):
        return f"{self.name}: sum = {sum(i * i for i in range(n))}"


heavy = HeavyActor.remote("Worker1")
print(f"2. Resource-constrained actor: {ray.get(heavy.compute.remote(10_000))}")


# 3. Actor handle passed to tasks
@ray.remote
class MessageActor:
    def __init__(self):
        self.messages = []

    def add(self, msg):
        self.messages.append(msg)

    def get_and_clear(self):
        msgs = self.messages
        self.messages = []
        return msgs


@ray.remote
def worker(actor_handle, msg):
    actor_handle.add.remote(msg)
    return f"sent: {msg}"


msg_actor = MessageActor.remote()
tasks = [worker.remote(msg_actor, f"hello_{i}") for i in range(5)]
ray.get(tasks)
print(f"3. Actor handle passing: {ray.get(msg_actor.get_and_clear.remote())}")


# 4. ActorPool for concurrent task dispatching
from ray.util import ActorPool


@ray.remote
class Worker:
    def work(self, x):
        return x * x


pool = ActorPool([Worker.remote() for _ in range(4)])
results = list(map(lambda v: v, pool.map(lambda a, v: a.work.remote(v), range(10))))
print(f"4. ActorPool: {results}")


# 5. Named actor (globally accessible)
@ray.remote
class GlobalState:
    def __init__(self):
        self.state = {}

    def set(self, k, v):
        self.state[k] = v

    def get(self, k):
        return self.state.get(k)


store = GlobalState.options(name="global_store").remote()
ray.get(store.set.remote("_wait", True))
ray.get(store.set.remote("key1", "value1"))
print(f"5. Named actor: {ray.get(store.get.remote('key1'))}")


# 6. Actor lifecycle management
@ray.remote
class LifecycleActor:
    def __init__(self):
        print("Actor created")

    def ping(self):
        return "pong"

    def __del__(self):
        print("Actor destroyed")


la = LifecycleActor.remote()
print(f"6. Lifecycle: {ray.get(la.ping.remote())}")
ray.kill(la)

ray.shutdown()
