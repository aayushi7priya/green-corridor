#!/bin/sh
# Lets one Docker image serve both Condense Applications (the Transform and
# the Input-side producer) -- RUN_TARGET picks which script runs, set per
# deployment via its env vars. Defaults to the Transform since that's the
# more commonly (re)deployed one.
#
# Runs from inside green_corridor/ (not /app) so it matches main.py's own
# invocation convention (`cd green_corridor && python -m main`), where
# green_corridor is the sys.path root rather than a package itself. That lets
# condense_bridge.py import stages/sim/core modules the same unqualified way
# main.py already does, instead of needing its own separate reimplementation
# of logic those modules already have.
set -e
cd green_corridor
exec python -m "${RUN_TARGET:-condense_bridge}"
