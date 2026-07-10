"""
Ray Examples: Batch Job Submission Script
===========================================
Submit all example scripts to a Ray cluster for verification.
Usage:
    set RAY_ADDRESS=http://<cluster-ip>:8265
    python batch_submit.py --wait
    python batch_submit.py --wait --timeout 600
"""

import os
import sys
import time
import argparse
from pathlib import Path

try:
    from ray.job_submission import JobSubmissionClient
except ImportError:
    print("ray[job] not installed. Run: pip install 'ray[job]'")
    sys.exit(1)

HERE = Path(__file__).parent

SCRIPTS = [
    # (relative_path, pip_packages, display_name)
    ("01_ray_core/01_tasks.py", [], "Core Tasks"),
    ("01_ray_core/02_actors.py", [], "Core Actors"),
    ("01_ray_core/03_objects.py", [], "Core Objects"),
    ("01_ray_core/04_placement_groups.py", [], "Core Placement Groups"),
    ("02_ray_data/01_create_dataset.py", [], "Data Create Dataset"),
    ("02_ray_data/02_transform.py", [], "Data Transform"),
    ("02_ray_data/03_inference.py", [], "Data Inference"),
    ("03_ray_train/01_basic_pytorch_train.py", ["torch"], "Train PyTorch"),
    ("04_ray_tune/01_hyperparameter_tuning.py", ["torch", "optuna"], "Tune Hyperparameter"),
    ("04_ray_tune/02_integration_tune_train.py", ["torch"], "Tune Train Integration"),
    ("06_ray_rllib/01_basic_rl.py", ["torch", "optuna"], "RLlib Basic RL"),
    ("07_ray_cluster/01_cluster_basics.py", [], "Cluster Basics"),
    ("08_ray_runtime_env/01_runtime_env_basics.py", [], "Runtime Env Basics"),
]

# Not included (not verified or need special setup):
# 03_ray_train/02_tensorflow_train.py   - needs tensorflow (not on cluster)
# 05_ray_serve/01_basic_serve.py        - needs asyncio + serve refactor
# 05_ray_serve/02_serve_pipeline.py     - needs asyncio + serve refactor
# 07_ray_cluster/02_remote_cluster.py   - config-only, no ray.init()


def wait_for_job(client, job_id, timeout=300):
    start = time.time()
    while time.time() - start < timeout:
        status = client.get_job_status(job_id)
        if status in ("SUCCEEDED", "FAILED", "STOPPED"):
            return status
        time.sleep(10)
    return "TIMEOUT"


def main():
    p = argparse.ArgumentParser(description="Batch submit Ray examples")
    p.add_argument("--address",
                   default=os.environ.get("RAY_ADDRESS", "http://127.0.0.1:8265"),
                   help="Ray cluster dashboard address")
    p.add_argument("--wait", action="store_true",
                   help="Wait for each job to finish before submitting the next")
    p.add_argument("--timeout", type=int, default=300,
                   help="Timeout per job in seconds (default: 300)")
    p.add_argument("--no-wait", action="store_false", dest="wait",
                   help="Submit all jobs without waiting")
    p.add_argument("--script", help="Submit only a specific script (relative path)")
    args = p.parse_args()

    client = JobSubmissionClient(args.address)
    results = []

    scripts = [(s, pip, d) for s, pip, d in SCRIPTS
               if not args.script or args.script in s]

    if not scripts:
        print(f"No scripts match filter: {args.script}")
        sys.exit(1)

    print(f"Ray cluster: {args.address}")
    print(f"Working dir: {HERE}")
    print(f"Scripts to submit: {len(scripts)}")
    print()

    for script_path, pip_pkgs, display in scripts:
        full_path = HERE / script_path
        if not full_path.exists():
            print(f"  [!] SKIP {display}: {full_path} not found")
            results.append((display, script_path, "SKIP (not found)"))
            continue

        print(f"  [{display}] submitting {script_path} ...", end=" ", flush=True)

        runtime_env = {"working_dir": str(HERE)}
        if pip_pkgs:
            runtime_env["pip"] = pip_pkgs

        try:
            job_id = client.submit_job(
                entrypoint=f"python {script_path}",
                runtime_env=runtime_env,
            )
            print(f"job_id={job_id}", flush=True)

            if args.wait:
                print(f"     waiting ...", end=" ", flush=True)
                status = wait_for_job(client, job_id, args.timeout)
                print(f"status={status}", flush=True)
                results.append((display, script_path, status))
            else:
                results.append((display, script_path, f"SUBMITTED ({job_id})"))

        except Exception as e:
            print(f"ERROR: {e}", flush=True)
            results.append((display, script_path, f"ERROR: {e}"))

    print()
    print("=" * 70)
    print("  BATCH SUBMISSION SUMMARY")
    print("=" * 70)
    print(f"  {'Script':<35} {'Status'}")
    print("  " + "-" * 67)
    for display, path, status in results:
        print(f"  {display:<35} {status}")
    print("=" * 70)

    passed = sum(1 for _, _, s in results if s == "SUCCEEDED")
    failed = sum(1 for _, _, s in results if s not in ("SUCCEEDED", "SUBMITTED"))
    submitted = sum(1 for _, _, s in results if s.startswith("SUBMITTED"))
    print(f"  Passed: {passed}  Failed: {failed}  Submitted: {submitted}")
    print("=" * 70)


if __name__ == "__main__":
    main()
