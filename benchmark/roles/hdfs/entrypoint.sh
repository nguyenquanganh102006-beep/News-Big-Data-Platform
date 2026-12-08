#!/bin/sh
set -eu
CLASSPATH="$(hadoop classpath --glob)"
export CLASSPATH
exec "$@"
