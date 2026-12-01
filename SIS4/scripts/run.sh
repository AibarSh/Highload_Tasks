#!/usr/bin/env bash
# Runs one service process; configuration comes from environment variables (12-factor).
cd "$(dirname "$0")/.."
exec java -Xms128m -Xmx${HEAP:-384m} -XX:+UseSerialGC -cp "build/classes:$(bash cp.sh)" sis4.Main
