"""CPU budget of the depth pipeline, shared with depth_cpu.sh.

The global setting is DEPTH_CPU_PERCENT in depth_cpu.conf (default 30).
Importing this module also applies the affinity cap to a Python entry point
that was started without the shell helper; child processes inherit it.
"""
import os

_HERE = os.path.dirname(os.path.abspath(__file__))
_CONF = os.path.join(_HERE, "depth_cpu.conf")


def _conf_percent():
    try:
        with open(_CONF, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line.startswith("DEPTH_CPU_PERCENT="):
                    return int(line.split("=", 1)[1].strip())
    except (OSError, ValueError):
        pass
    return 30


def cpu_percent():
    value = os.environ.get("DEPTH_CPU_PERCENT")
    try:
        percent = int(value) if value else _conf_percent()
    except ValueError:
        percent = _conf_percent()
    return percent if 1 <= percent <= 100 else 30


def cpu_limit():
    """At most DEPTH_CPU_PERCENT of the available CPUs, at least one."""
    value = os.environ.get("DEPTH_CPU_LIMIT")
    if value:
        try:
            return max(1, int(value))
        except ValueError:
            pass
    try:
        cpus = len(os.sched_getaffinity(0))
    except AttributeError:
        cpus = os.cpu_count() or 1
    return max(1, cpus * cpu_percent() // 100)


def clamp_jobs(jobs):
    """An explicit -j cannot exceed the CPU budget."""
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
