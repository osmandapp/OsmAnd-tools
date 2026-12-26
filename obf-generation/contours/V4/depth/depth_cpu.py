"""CPU/thread budget of the depth pipeline, shared with depth_cpu.sh.

JOBS is the single multithreading setting: the shell helper pins the process
tree to JOBS CPUs and exports DEPTH_CPU_LIMIT; direct Python runs read JOBS
(or 4) and apply the same affinity. Importing this module also applies the
cap to a Python entry point that was started without the shell helper.
"""
import os


def _int_or(value, default):
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def cpu_limit():
    """At most JOBS CPUs (or DEPTH_CPU_LIMIT from the shell), at least one."""
    value = os.environ.get("DEPTH_CPU_LIMIT") or os.environ.get("JOBS") or "4"
    limit = max(1, _int_or(value, 4))
    try:
        cpus = len(os.sched_getaffinity(0))
    except AttributeError:
        cpus = os.cpu_count() or 1
    return min(limit, max(1, cpus))


def clamp_jobs(jobs):
    """An explicit -j cannot exceed JOBS."""
    return max(1, min(int(jobs), cpu_limit()))


def apply_affinity():
    """Pin this process (and its children) to the CPU budget."""
    if os.environ.get("DEPTH_CPU_APPLIED") == "1":
        return
    limit = cpu_limit()
    try:
        cpus = sorted(os.sched_getaffinity(0))[:limit]
        os.sched_setaffinity(0, set(cpus))
    except (AttributeError, OSError):
        cpus = []
    for key in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS",
                "NUMEXPR_NUM_THREADS", "VECLIB_MAXIMUM_THREADS", "GDAL_NUM_THREADS"):
        os.environ[key] = str(limit)
    os.environ["DEPTH_CPU_LIMIT"] = str(limit)
    os.environ["DEPTH_CPU_APPLIED"] = "1"


apply_affinity()

if __name__ == "__main__":
    print(cpu_limit())
