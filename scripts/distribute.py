"""Publish a checked, signed Maven version with no build tools or stored credentials."""

import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path
from xml.etree import ElementTree
from zipfile import ZipFile, ZipInfo

REPO = "prokrust-ai/prokrust-java"
KEY = "1232D004354531CB3BCFC5AF44FBC12EECE79018"
SUFFIXES = (".pom", ".jar", "-sources.jar", "-javadoc.jar")
DIGESTS = ("md5", "sha1", "sha256", "sha512")


def run(*args):
    return subprocess.check_output(args)


def require(condition, message):
    if not condition:
        raise ValueError(message)


def files_for(version):
    stem = f"prokrust-sdk-{version}"
    return [stem + ext for ext in SUFFIXES]


def validate(directory, version, key):
    names = files_for(version)
    expected = {
        name + ext
        for name in names
        for ext in ("", ".asc", ".md5", ".sha1", ".sha256", ".sha512")
    }
    require({p.name for p in directory.iterdir()} == expected, "Unexpected Maven files")
    require(
        all(p.is_file() and not p.is_symlink() for p in directory.iterdir()),
        "Expected regular files",
    )
    pom = ElementTree.parse(directory / names[0]).getroot()
    coords = [
        pom.findtext("{*}" + field) for field in ("groupId", "artifactId", "version")
    ]
    require(
        coords == ["ai.prokrust", "prokrust-sdk", version],
        "Unexpected Maven coordinates",
    )
    with tempfile.TemporaryDirectory() as home:
        gpg = ("gpg", "--batch", "--no-options", "--homedir", home)
        run(*gpg, "--import", key)
        for name in names:
            data = (directory / name).read_bytes()
            for alg in DIGESTS:
                digest = hashlib.new(alg, data).hexdigest()
                require(
                    (directory / f"{name}.{alg}").read_text().strip() == digest,
                    f"Invalid {alg} for {name}",
                )
            status = run(
                *gpg,
                "--status-fd=1",
                "--verify",
                directory / (name + ".asc"),
                directory / name,
            )
            require(
                b"[GNUPG:] VALIDSIG " + KEY.encode() + b" " in status,
                "Unexpected signing key",
            )


def prepare_branch(repo, signed, relative, version):
    """Read any prior branch into the index only. Keep published signatures on retry."""

    def git(*args):
        return run("git", "-C", repo, *args)

    parent = []
    if git("ls-remote", "--heads", "origin", "refs/heads/maven").strip():
        git("fetch", "--depth=1", "--no-tags", "origin", "refs/heads/maven")
        parent = ["-p", "FETCH_HEAD"]
        git("read-tree", "FETCH_HEAD")
        existing = (
            git("ls-tree", "-r", "FETCH_HEAD", "--", relative).decode().splitlines()
        )
        if existing:
            expected = {str(relative / p.name) for p in signed.iterdir()}
            for entry in existing:
                meta, path = entry.split("\t")
                require(
                    meta.startswith("100644 blob ") and path in expected,
                    "Unexpected version entry",
                )
                prior = git("show", "FETCH_HEAD:" + path)
                current = signed / Path(path).name
                if path.endswith(".asc"):
                    current.write_bytes(prior)
                else:
                    require(
                        current.read_bytes() == prior, f"Refusing to overwrite {path}"
                    )
                expected.remove(path)
            require(not expected, "Published version is incomplete")
            return None
    for file in sorted(signed.iterdir()):
        digest = git("hash-object", "-w", file).decode().strip()
        git(
            "update-index",
            "--add",
            "--cacheinfo",
            "100644",
            digest,
            relative / file.name,
        )
    tree = git("write-tree").decode().strip()
    return (
        git(
            "-c",
            "user.name=github-actions[bot]",
            "-c",
            "user.email=41898282+github-actions[bot]@users.noreply.github.com",
            "commit-tree",
            tree,
            *parent,
            "-m",
            f"chore: publish Maven version {version}",
        )
        .decode()
        .strip()
    )


def pending_assets(tag, files):
    release = json.loads(run("gh", "api", f"repos/{REPO}/releases/tags/{tag}"))
    require(
        release["tag_name"] == tag
        and not release["draft"]
        and release["prerelease"] == ("-rc." in tag),
        "Unexpected GitHub release",
    )
    assets = {asset["name"]: asset for asset in release["assets"]}
    missing = []
    for file in files:
        if file.name not in assets:
            missing.append(file)
            continue
        asset = assets[file.name]
        digest = "sha256:" + hashlib.sha256(file.read_bytes()).hexdigest()
        require(
            asset["state"] == "uploaded" and asset["digest"] == digest,
            f"Conflicting release asset {file.name}",
        )
    require(
        not (missing and release["immutable"]),
        "Cannot add missing assets to an immutable release",
    )
    return missing


def publish(tag):
    require(os.environ["GITHUB_REPOSITORY"] == REPO, "Wrong destination repository")
    require(
        re.fullmatch(r"v[0-9]+\.[0-9]+\.[0-9]+(-rc\.[1-9][0-9]*)?", tag),
        "Invalid version",
    )
    version = tag[1:]
    relative = Path("ai/prokrust/prokrust-sdk", version)
    signed = Path("signed").resolve() / relative
    key = Path("signed/signing-key.asc")
    validate(signed, version, key)

    with tempfile.TemporaryDirectory() as work:
        run("git", "init", "-q", "-b", "maven", work)
        run(
            "git",
            "-C",
            work,
            "remote",
            "add",
            "origin",
            f"https://github.com/{REPO}.git",
        )
        commit = prepare_branch(work, signed, relative, version)
        if commit is None:
            validate(signed, version, key)

        # Fixed ZIP metadata makes an interrupted release reproducible.
        bundle = Path(work) / f"prokrust-sdk-{version}-maven.zip"
        with ZipFile(bundle, "w") as archive:
            for file in sorted(signed.iterdir()):
                archive.writestr(ZipInfo(str(relative / file.name)), file.read_bytes())
        assets = [signed / name for name in files_for(version)] + [bundle, key]
        missing = pending_assets(tag, assets)
        if commit:
            # The non-forced push fails if a concurrent publisher has advanced maven.
            run(
                "git",
                "-C",
                work,
                "-c",
                "credential.helper=",
                "-c",
                "credential.helper=!gh auth git-credential",
                "push",
                "origin",
                f"{commit}:refs/heads/maven",
            )
        if missing:
            run("gh", "release", "upload", tag, "--repo", REPO, *missing)
        require(
            not pending_assets(tag, assets), "Missing release assets after publication"
        )


if __name__ == "__main__":
    publish(sys.argv[1])
