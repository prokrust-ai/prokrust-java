#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
version=${1#v}
[[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+(-rc\.[1-9][0-9]*)?$ ]]
origin=https://raw.githubusercontent.com/prokrust-ai/prokrust-java/maven
relative=ai/prokrust/prokrust-sdk/$version
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/src/main/java"
cp examples/Workflow.java "$work/src/main/java/"
cp .github/maven-ci.xml "$work/settings.xml"
cd "$work"
cat > pom.xml <<XML
<project xmlns="http://maven.apache.org/POM/4.0.0">
  <modelVersion>4.0.0</modelVersion>
  <groupId>example</groupId><artifactId>consumer</artifactId><version>1</version>
  <repositories>
    <repository>
      <id>prokrust</id><url>$origin</url>
      <releases><checksumPolicy>fail</checksumPolicy></releases>
      <snapshots><enabled>false</enabled></snapshots>
    </repository>
  </repositories>
  <dependencies>
    <dependency>
      <groupId>ai.prokrust</groupId><artifactId>prokrust-sdk</artifactId><version>$version</version>
    </dependency>
  </dependencies>
</project>
XML
mvn -B -ntp -s settings.xml -Dmaven.repo.local="$work/repo" \
  org.apache.maven.plugins:maven-compiler-plugin:3.14.1:compile -Dmaven.compiler.release=17 -Dproject.build.sourceEncoding=UTF-8
test -s target/classes/Workflow.class
cd "repo/$relative"
for ext in pom jar; do
  file="prokrust-sdk-$version.$ext"
  grep -Fq "$file>prokrust=" _remote.repositories
  curl -fsS --retry 3 "$origin/$relative/$file.sha256" > digest
  printf '%s  %s\n' "$(cat digest)" "$file" | shasum -a 256 -c -
done
