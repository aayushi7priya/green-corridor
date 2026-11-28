#!/bin/sh
# Lets one Docker image serve both Condense Applications (the Transform and
# the Input-side producer) -- RUN_TARGET picks which script runs, set per
# deployment via its env vars. Defaults to the Transform since that's the
# more commonly (re)deployed one.
set -e
exec python -m "green_corridor.${RUN_TARGET:-condense_bridge}"
