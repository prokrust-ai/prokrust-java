"""Prepare an unsigned Maven repository tree in a disposable checkout."""

import re
import shutil
import subprocess
import sys
from pathlib import Path
from xml.etree import ElementTree
from zipfile import ZipFile

POM = Path("pom.xml")
ARTIFACT = "prokrust-sdk"


def version_for(tag: str) -> str:
    number = r"(?:0|[1-9][0-9]*)"
    if not re.fullmatch(rf"v{number}\.{number}\.{number}(?:-rc\.[1-9][0-9]*)?", tag):
        raise ValueError("Expected vMAJOR.MINOR.PATCH or vMAJOR.MINOR.PATCH-rc.N")
    return tag[1:]


def coordinates(data: bytes) -> tuple[str, ...]:
    project = ElementTree.fromstring(data)
    return tuple(
        project.findtext("{http://maven.apache.org/POM/4.0.0}" + field)
        for field in ("groupId", "artifactId", "version")
    )


def prepare(version: str) -> None:
    original = POM.read_text()
    updated, count = re.subn(
        r"^  <version>[^<]+</version>$",
        f"  <version>{version}</version>",
        original,
        flags=re.MULTILINE,
    )
    if count != 1 or coordinates(updated.encode()) != ("ai.prokrust", ARTIFACT, version):
        raise ValueError("Unexpected Maven coordinates")
    POM.write_text(updated)


def package(version: str) -> None:
    subprocess.run(["./scripts/check.sh"], check=True)
    dest = Path("target/repository/ai/prokrust", ARTIFACT, version)
    dest.mkdir(parents=True)
    stem = f"{ARTIFACT}-{version}"
    shutil.copyfile(POM, dest / f"{stem}.pom")
    for suffix, entry in (
        (".jar", "ai/prokrust/sdk/ProkrustClient.class"),
        ("-sources.jar", "ai/prokrust/sdk/ProkrustClient.java"),
        ("-javadoc.jar", "ai/prokrust/sdk/ProkrustClient.html"),
    ):
        path = Path("target", stem + suffix)
        with ZipFile(path) as jar:
            if not jar.read(entry) or jar.testzip():
                raise ValueError(f"Invalid archive {path}")
            if suffix == ".jar":
                embedded = jar.read(f"META-INF/maven/ai.prokrust/{ARTIFACT}/pom.xml")
                if embedded != POM.read_bytes():
                    raise ValueError("Packaged POM differs from release POM")
        shutil.copyfile(path, dest / path.name)


if __name__ == "__main__":
    version = version_for(sys.argv[1])
    prepare(version)
    package(version)
