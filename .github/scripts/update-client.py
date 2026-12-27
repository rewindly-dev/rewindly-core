"""Open a client PR pinning the three published rewindlyd binaries."""

import base64
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys

ASSETS = (
    "rewindlyd-darwin-aarch64",
    "rewindlyd-linux-aarch64",
    "rewindlyd-linux-x86_64",
)
MANIFEST = "rewindly-core.json"


def version_number(version):
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", version):
        raise ValueError(f"Expected a stable version, got {version}")
    return tuple(map(int, version.split(".")))


def digest(path):
    with path.open("rb") as binary:
        if not binary.peek(1):
            raise ValueError(f"Empty asset: {path}")
        return hashlib.file_digest(binary, "sha512").hexdigest()


def api(repo, endpoint, method="GET", **fields):
    command = ["gh", "api", f"repos/rewindly-dev/{repo}/{endpoint}", "-X", method]
    for key, value in fields.items():
        command.extend(["-f", f"{key}={value}"])
    return json.loads(subprocess.check_output(command))


def manifest(repo, ref):
    file = api(repo, f"contents/{MANIFEST}", ref=ref)
    return json.loads(base64.b64decode(file["content"])), file["sha"]


def prepare_branch(repo, base, branch, title, current, target):
    ref = f"refs/heads/{branch}"
    refs = api(repo, f"git/matching-refs/heads/{branch}")
    head = next((item["object"]["sha"] for item in refs if item["ref"] == ref), None)
    if head is None:
        api(repo, "git/refs", "POST", ref=ref, sha=base)
        head = base

    pinned, sha = manifest(repo, head)
    if pinned == target:
        return
    if pinned != current:
        raise ValueError(f"Unexpected pins on {branch}, refusing to overwrite")

    content = json.dumps(target, indent=2) + "\n"
    api(repo, f"contents/{MANIFEST}", "PUT", branch=branch, message=title,
        content=base64.b64encode(content.encode()).decode(), sha=sha)


def release_manifest(tag, assets):
    version = tag.removeprefix("v")
    version_number(version)
    hashes = {name: digest(assets / name) for name in ASSETS}
    return {"version": version, "sha512": hashes}


def update(repo, pins):
    version = pins["version"]
    tag = f"v{version}"
    base = api(repo, "git/ref/heads/main")["object"]["sha"]
    current, _ = manifest(repo, base)
    if version_number(current["version"]) >= version_number(version):
        print(f"{repo} already pins {current['version']}")
        return
    if set(current["sha512"]) != set(ASSETS):
        raise ValueError(f"Unexpected asset list in {repo}")

    branch = f"update-core-{tag}"
    pulls = api(repo, "pulls", head=f"rewindly-dev:{branch}", base="main", state="all")
    if pulls:
        print(pulls[0]["html_url"])
        return

    target = {**current, **pins}
    title = f"Update rewindly-core to {tag}"
    prepare_branch(repo, base, branch, title, current, target)
    release = f"https://github.com/rewindly-dev/rewindly-core/releases/tag/{tag}"
    body = f"Update the daemon version and SHA-512 pins for [rewindly-core {tag}]({release})."
    pull = api(repo, "pulls", "POST", base="main", head=branch, title=title, body=body)
    print(pull["html_url"])


if __name__ == "__main__":
    match sys.argv[1:]:
        case ["manifest", tag, directory]:
            pins = release_manifest(tag, Path(directory))
            print(f"manifest={json.dumps(pins)}")
        case ["update", repo, data]:
            update(repo, json.loads(data))
        case _:
            sys.exit("Expected manifest TAG DIRECTORY or update REPO JSON")
