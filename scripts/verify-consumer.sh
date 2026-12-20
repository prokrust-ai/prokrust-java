#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ $# != 1 || ! "$1" =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-rc\.[1-9][0-9]*)?$ ]]; then
  echo "Expected a published tag such as v0.1.0-rc.1 or v0.1.0" >&2
  exit 2
fi
version=${1#v}
origin=https://raw.githubusercontent.com/prokrust-ai/prokrust-java/maven
relative=ai/prokrust/prokrust-sdk/$version
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/src/main/java"
# Historical releases predate typed authoring. Verify their shared read-only API.
case "$version" in
  0.1.0-rc.1|0.1.0-rc.2|0.2.0) consumer=Tables; cp examples/Tables.java "$work/src/main/java/" ;;
  *) consumer=Workflow; cp examples/*.java "$work/src/main/java/" ;;
esac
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
test -s "target/classes/$consumer.class"
cd "repo/$relative"
for ext in pom jar; do
  file="prokrust-sdk-$version.$ext"
  # Maven Resolver's private cache markers vary across Maven versions.
  # Compare the resolved bytes with an independent anonymous download.
  url="$origin/$relative/$file"
  curl -q -fsS --retry 3 "$url" -o "$work/$file"
  cmp "$file" "$work/$file"
  digest=$(curl -q -fsS --retry 3 "$url.sha256")
  [[ "$digest" =~ ^[0-9a-f]{64}$ ]] || { echo "Invalid SHA-256 for $file" >&2; exit 1; }
  printf '%s  %s\n' "$digest" "$file" | shasum -a 256 -c -
done
