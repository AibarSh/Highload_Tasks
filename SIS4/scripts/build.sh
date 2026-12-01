#!/usr/bin/env bash
# Sandbox-style build (no Maven): compiles the checked-in generated protobuf/gRPC sources (gen/) + src/main/java against OS-packaged jars.
# On a normal machine prefer:  mvn -DskipTests package
set -e; cd "$(dirname "$0")/.."
CP=$(bash cp.sh); mkdir -p build/classes build/test-classes
javac --release 17 -d build/classes -cp "$CP" $(find gen src/main/java -name '*.java')
cp src/main/resources/schema.sql build/classes/
J=/usr/share/java/junit-platform-console-standalone.jar
[ -f $J ] && javac --release 17 -d build/test-classes -cp "build/classes:$CP:$J" src/test/java/sis4/*.java
echo "built; run tests: java -jar $J -cp build/classes:build/test-classes:\$(bash cp.sh) --scan-classpath build/test-classes"
