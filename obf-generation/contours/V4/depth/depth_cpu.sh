# CPU budget for the depth pipeline.
#
# Source this file at the start of every top-level script. It restricts the
# process tree to DEPTH_CPU_PERCENT (default 30) of the CPUs available to it,
# sets the thread limits of GDAL, OpenMP and the JVM, and exports
# DEPTH_CPU_LIMIT for the Python helpers.
#
# The cap is a CPU affinity of floor(nproc * percent / 100) CPUs, at least
# one. Children inherit the affinity, so parallel tiles and regions share the
# same budget instead of each taking 30% of the machine. Child scripts inherit
# DEPTH_CPU_APPLIED, so sourcing this file again does not shrink the budget a
# second time.
#
# On a machine where 30% is less than one CPU the pipeline still uses one CPU.

_depth_cpu_dir=$(cd "$(dirname "${BASH_SOURCE[0]:-$0}")" && pwd)
if [ -z "${DEPTH_CPU_PERCENT:-}" ] && [ -f "$_depth_cpu_dir/depth_cpu.conf" ]; then
    . "$_depth_cpu_dir/depth_cpu.conf"
fi

depth_cpu_limit() {
    if [ -n "${DEPTH_CPU_LIMIT:-}" ]; then
        case "$DEPTH_CPU_LIMIT" in
            ''|*[!0-9]*) ;;
            *) if [ "$DEPTH_CPU_LIMIT" -ge 1 ]; then printf '%s\n' "$DEPTH_CPU_LIMIT"; return 0; fi ;;
        esac
    fi
    _n=$(nproc 2>/dev/null || echo 1)
    _p=${DEPTH_CPU_PERCENT:-30}
    case "$_p" in ''|*[!0-9]*) _p=30 ;; esac
    [ "$_p" -ge 1 ] && [ "$_p" -le 100 ] || _p=30
    _l=$((_n * _p / 100))
    [ "$_l" -ge 1 ] || _l=1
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
    _p=${DEPTH_CPU_PERCENT:-30}
    case "$_p" in ''|*[!0-9]*) _p=30 ;; esac
    [ "$_p" -ge 1 ] && [ "$_p" -le 100 ] || _p=30
    DEPTH_CPU_PERCENT=$_p
    DEPTH_CPU_LIMIT=$(depth_cpu_limit)
    export DEPTH_CPU_PERCENT DEPTH_CPU_LIMIT
    export OMP_NUM_THREADS="$DEPTH_CPU_LIMIT"
    export OPENBLAS_NUM_THREADS="$DEPTH_CPU_LIMIT"
    export MKL_NUM_THREADS="$DEPTH_CPU_LIMIT"
    export NUMEXPR_NUM_THREADS="$DEPTH_CPU_LIMIT"
    export VECLIB_MAXIMUM_THREADS="$DEPTH_CPU_LIMIT"
    export GDAL_NUM_THREADS="$DEPTH_CPU_LIMIT"
    # Cap JVM parallelism without touching the per-script JAVA_OPTS memory settings.
    # An existing ActiveProcessorCount is replaced so the cap cannot be bypassed.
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

depth_cpu_apply
