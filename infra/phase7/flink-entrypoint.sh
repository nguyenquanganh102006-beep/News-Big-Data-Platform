#!/bin/sh
set -eu
export HADOOP_CLASSPATH="$("$HADOOP_HOME/bin/hadoop" classpath --glob)"
exec /docker-entrypoint.sh "$@"
