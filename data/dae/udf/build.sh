#!/bin/bash
# Builds the benchmark UDF jars used by the cluster scripts:
#   bench-proto-udf.jar  gen_proto_body, proto_uid, proto_country, proto_blank, proto_anon
#   bench-fmt-udf.jar    gen_{avro,json,msgpack,xml}_body
# The UDFs generate and inspect message bodies with the HiveDAE format classes,
# so they compile against the HiveDAE distribution.
#
#   JDK21_HOME=... HIVE_DIST=... HADOOP_DIST=... ./build.sh [output-dir]
# Copy the jars to the directory mounted into HiveServer2 as /policies.
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
out="${1:-$here}"
JAVA="${JDK21_HOME:?set JDK21_HOME to a JDK 21 home}/bin"
CP="${HIVE_DIST:?set HIVE_DIST to the unpacked HiveDAE distribution}/lib/*:${HADOOP_DIST:?set HADOOP_DIST to an unpacked hadoop-3.4.1}/share/hadoop/common/*"
work="$(mktemp -d)"; trap 'rm -rf "$work"' EXIT
mkdir -p "$work/proto" "$work/fmt" "$out"
"$JAVA/javac" -nowarn -cp "$CP" -d "$work/proto" "$here"/bench/GenProtoBody.java "$here"/bench/Proto*.java
"$JAVA/javac" -nowarn -cp "$CP" -d "$work/fmt" "$here"/bench/Gen{Avro,Json,Msgpack,Xml}Body.java
"$JAVA/jar" cf "$out/bench-proto-udf.jar" -C "$work/proto" .
"$JAVA/jar" cf "$out/bench-fmt-udf.jar" -C "$work/fmt" .
ls -l "$out"/bench-*-udf.jar
