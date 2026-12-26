#!/bin/sh
# nextest wrapper script (macOS): close every inherited FIFO beyond
# stdin/stdout/stderr, then exec the test binary (#2641, #1779, #2618).
#
# nextest creates each test's stdout/stderr pipe with `pipe()` and only then
# sets FD_CLOEXEC, so a sibling test process spawned in that window inherits
# the write end. The pre-main sanitiser (tests/common/inherited_pipes.rs)
# closes such strays, but on macOS a large, freshly linked test binary takes
# 0.25-3 s to reach its pre-main constructors (the OS validates the ~400 MB
# image on exec, serialised across parallel siblings), so the stray outlives
# the 500 ms leak-timeout and nextest fails the OTHER test with LEAK-FAIL.
# This small, Apple-signed shell starts in milliseconds, so it closes the
# stray before that slow exec begins. Only FIFOs are closed, matching the
# sanitiser; the sanitiser stays as the second line of defence.
for fd in /dev/fd/*; do
    n=${fd##*/}
    case $n in '' | *[!0-9]*) continue ;; esac
    if [ "$n" -gt 2 ] && [ -p "$fd" ]; then
        eval "exec $n>&-"
    fi
done
exec "$@"
