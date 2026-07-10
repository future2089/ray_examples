"""
Ray Runtime Environment
=======================
Runtime environments allow per-job dependency isolation
(pip packages, conda envs, working directory, env vars).
"""

import ray
import os

ray.init(ignore_reinit_error=True)


# 1. Runtime env with pip packages
@ray.remote(runtime_env={"pip": ["numpy", "pandas"]})
def pip_task():
    import numpy as np
    import pandas as pd
    return f"numpy={np.__version__}, pandas={pd.__version__}"


result = ray.get(pip_task.remote())
print(f"1. Pip runtime env: {result}")


# 2. Runtime env with environment variables
@ray.remote(runtime_env={"env_vars": {"MY_VAR": "my_value"}})
def env_var_task():
    return os.environ.get("MY_VAR")


print(f"2. Env vars: {ray.get(env_var_task.remote())}")


# 3. Runtime env with working directory (upload local files)
# @ray.remote(runtime_env={
#     "working_dir": "./my_module",
# })
# def module_task():
#     from my_module import helper
#     return helper.run()


# 4. Runtime env with conda environment
@ray.remote(runtime_env={
    "conda": {
        "dependencies": ["numpy", "pip", {
            "pip": ["requests"],
        }],
    },
})
def conda_task():
    import numpy as np
    import requests
    return f"numpy={np.__version__}, requests={requests.__version__}"


# Note: conda env creation is slow; uncomment only if needed
# print(f"4. Conda env: {ray.get(conda_task.remote())}")
print("4. Conda runtime env example (requires conda, commented out)")


# 5. Exclusive runtime env per-actor
@ray.remote(runtime_env={"pip": ["transformers"]})
class HFModelActor:
    def check(self):
        import transformers
        return f"transformers={transformers.__version__}"


actor = HFModelActor.remote()
print(f"5. Per-actor runtime env: {ray.get(actor.check.remote())}")


# 6. Sharing runtime env across tasks with ray.init
# ray.init(
#     runtime_env={
#         "pip": ["numpy", "pandas"],
#         "env_vars": {"SHARED": "true"},
#     },
# )


# 7. Uploading local files/directories as working_dir
# ray.init(
#     runtime_env={
#         "working_dir": ".",
#         "excludes": [".git", "__pycache__", "*.pyc"],
#     },
# )

print("7. working_dir runtime env: uploads local directory to cluster")


# 8. Using py_modules for specific modules
# ray.init(
#     runtime_env={
#         "py_modules": ["./my_package.zip"],
#     },
# )
print("8. py_modules: ships specific Python packages to cluster")

ray.shutdown()
