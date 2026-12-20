#!/bin/sh
set -eu
cd "$(dirname "$0")/.."

# Stage code generators on a hosted Linux runner. Maven itself only needs a JDK.
if [ "$(uname -sm)" = "Linux x86_64" ]; then
  mkdir -p target/tools
  export PATH="$PWD/target/tools:$PATH"
  download() {
    curl -fsSL --retry 3 "$2" -o "target/tools/$1"
    printf '%s  target/tools/%s\n' "$3" "$1" | sha256sum -c -
    chmod +x "target/tools/$1"
  }
  download buf https://github.com/bufbuild/buf/releases/download/v1.76.0/buf-Linux-x86_64 \
    a5207dc47826c273d84ce310b803e802c44d5de7d00e999ab3f240905696a0b8
  download protoc https://maven-central.storage-download.googleapis.com/maven2/com/google/protobuf/protoc/4.37.0/protoc-4.37.0-linux-x86_64.exe \
    c1a0b2f4ad929f6ab168eb7eb1af9b6be10c9ad634cc37f858ecc4ca3b9eb2f8
fi
./scripts/generate.sh --check
python3 -B -m unittest scripts.test_distribute
mvn -B -ntp clean verify

# Compile a plain Java consumer using only the packaged JAR and its runtime dependencies.
mvn -B -ntp org.apache.maven.plugins:maven-dependency-plugin:3.9.0:build-classpath \
  -DincludeScope=runtime -Dmdep.outputFile=target/runtime-classpath
version=$(python3 -B -c 'from scripts.release import coordinates, POM; print(coordinates(POM.read_bytes())[2])')
classpath="target/prokrust-sdk-$version.jar:$(cat target/runtime-classpath)"
javac --release 17 -d target/example -cp "$classpath" examples/*.java src/test/consumer/PackagedExamples.java
java -cp "target/example:$classpath" PackagedExamples
