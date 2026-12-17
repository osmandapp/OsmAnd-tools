# CPU/thread budget for the depth pipeline.
#
# JOBS is the single multithreading setting: every entry script parses its -j,
# clamps it with depth_cpu_clamp and calls depth_cpu_apply after parsing. The
# helper pins the process tree to JOBS CPUs (at most nproc) and sets the GDAL,
# OpenMP and JVM thread limits to the same number. Child scripts inherit
# DEPTH_CPU_APPLIED, so they do not shrink the budget a second time.
#
# A direct run without -j uses the JOBS environment variable, or 4 if it is
# not set.

depth_cpu_limit() {
    _l=""
    if [ -n "${DEPTH_CPU_LIMIT:-}" ]; then
        case "$DEPTH_CPU_LIMIT" in
            ''|*[!0-9]*) ;;
            *) _l=$DEPTH_CPU_LIMIT ;;
        esac
    fi
    _l=${_l:-${JOBS:-4}}
    case "$_l" in ''|*[!0-9]*) _l=4 ;; esac
    [ "$_l" -ge 1 ] || _l=1
    _n=$(nproc 2>/dev/null || echo 1)
    [ "$_l" -le "$_n" ] || _l=$_n
    printf '%s\n' "$_l"
}

depth_cpu_clamp() {
    _v=${1:-1}
    case "$_v" in ''|*[!0-9]*) _v=1 ;; esac
    [ "$_v" -ge 1 ] || _v=1
    _l=$(depth_cpu_limit)
    [ "$_v" -le "$_l" ] || _v=$_l
    printf '%s\n' "$_v"
}

depth_cpu_apply() {
    [ "${DEPTH_CPU_APPLIED:-0}" = 1 ] && return 0
    DEPTH_CPU_LIMIT=$(depth_cpu_limit)
    export DEPTH_CPU_LIMIT
    export OMP_NUM_THREADS="$DEPTH_CPU_LIMIT"
    export OPENBLAS_NUM_THREADS="$DEPTH_CPU_LIMIT"
    export MKL_NUM_THREADS="$DEPTH_CPU_LIMIT"
    export NUMEXPR_NUM_THREADS="$DEPTH_CPU_LIMIT"
    export VECLIB_MAXIMUM_THREADS="$DEPTH_CPU_LIMIT"
    export GDAL_NUM_THREADS="$DEPTH_CPU_LIMIT"
    # Cap JVM parallelism without touching the per-script JAVA_OPTS memory settings.
    _jto=$(printf '%s' "${JAVA_TOOL_OPTIONS:-}" | sed -E 's/-XX:ActiveProcessorCount=[0-9]+//g')
    export JAVA_TOOL_OPTIONS="${_jto:+$_jto }-XX:ActiveProcessorCount=$DEPTH_CPU_LIMIT"
    if command -v taskset >/dev/null 2>&1; then
        _cpus=$(python3 - "$DEPTH_CPU_LIMIT" <<'PY' 2>/dev/null
import os, sys
n = max(1, int(sys.argv[1]))
cpus = sorted(os.sched_getaffinity(0))
print(",".join(map(str, cpus[:min(n, len(cpus))])))
PY
) || _cpus=""
        if [ -n "$_cpus" ]; then
            taskset -pc "$_cpus" $$ >/dev/null 2>&1 || echo "depth_cpu: could not set CPU affinity" >&2
        fi
    else
        echo "depth_cpu: taskset not found; CPU affinity is not limited (thread counts are)" >&2
    fi
    DEPTH_CPU_APPLIED=1
    export DEPTH_CPU_APPLIED
}
