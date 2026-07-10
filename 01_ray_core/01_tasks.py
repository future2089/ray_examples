"""
Ray Core: Tasks
===============
Remote functions (tasks) are the basic unit of computation in Ray.
Decorate a Python function with @ray.remote to run it on a cluster.
"""

import ray

ray.init(ignore_reinit_error=True)


# 1. Basic remote task
@ray.remote
def square(x):
    return x * x


futures = [square.remote(i) for i in range(10)]
results = ray.get(futures)
print(f"1. Basic tasks: {results}")


# 2. Task with dependencies
@ray.remote
def add(a, b):
    return a + b


x = square.remote(5)
y = square.remote(6)
z = add.remote(x, y)
print(f"2. Task chaining: 5^2 + 6^2 = {ray.get(z)}")


# 3. Specifying resource requirements
@ray.remote(num_cpus=1, num_gpus=0)
def cpu_task(n):
    return sum(i * i for i in range(n))


print(f"3. Resource-constrained task: {ray.get(cpu_task.remote(10_000))}")


# 4. Task with object refs via ray.put
large_data = list(range(100_000))
ref = ray.put(large_data)


@ray.remote
def process_data(data_ref):
    return sum(data_ref)


print(f"4. Task using ray.put ref: {ray.get(process_data.remote(ref))}")


# 5. Multiple returns from a task
@ray.remote(num_returns=3)
def split_sum(vals):
    n = len(vals) // 3
    return sum(vals[:n]), sum(vals[n:2 * n]), sum(vals[2 * n:])


a, b, c = split_sum.remote([1, 2, 3, 4, 5, 6])
print(f"5. Multiple returns: {ray.get([a, b, c])}")


# 6. Cancelling a task
@ray.remote
def long_task():
    import time
    time.sleep(30)
    return "done"


obj = long_task.remote()
ray.cancel(obj)
try:
    ray.get(obj)
except ray.exceptions.TaskCancelledError:
    print("6. Task cancelled successfully")

ray.shutdown()
