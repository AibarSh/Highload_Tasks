#!/usr/bin/env bash
# Classpath of the OS-packaged jars (sandbox build only; on your machine Maven resolves dependencies from pom.xml).
J=/usr/share/java; CP=""
for j in grpc-api grpc-core grpc-context grpc-netty grpc-protobuf grpc-protobuf-lite grpc-stub protobuf guava geronimo-annotation-1.3-spec perfmark-api error_prone_annotations postgresql HikariCP slf4j-api javassist; do
  [ -f $J/$j.jar ] && CP="$CP:$J/$j.jar"
done
for j in $J/netty-*.jar $J/failureaccess*.jar $J/animal-sniffer-annotations.jar; do
  case "$j" in *-[0-9]*.jar|*netty-all*) continue;; esac
  [ -f $j ] && CP="$CP:$j"
done
echo "${CP#:}"
