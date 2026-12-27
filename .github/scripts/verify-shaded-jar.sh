#!/usr/bin/env bash
# Verify a connector module's distributable jar: run ShadedJarSmoke with only that
# jar and slf4j-api on the classpath.
# Usage: verify-shaded-jar.sh <module> [<module> ...]
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
repo="${MAVEN_REPO_LOCAL:-$HOME/.m2/repository}"
slf4j="$(ls "$repo"/org/slf4j/slf4j-api/2.*/slf4j-api-2.*.jar | sort | tail -1)"

for module in "$@"; do
  jar="$(ls "$module"/target/spark-rabbitmq-streams-connector-*.jar | grep -v -e unshaded -e sources -e javadoc)"
  echo "== $module: $jar"
  java -cp "$jar:$slf4j" "$here/ShadedJarSmoke.java"
done
