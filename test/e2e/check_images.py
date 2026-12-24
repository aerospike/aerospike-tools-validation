#!/usr/bin/env python3
# Copyright 2026 Aerospike
# SPDX-License-Identifier: Apache-2.0
#
# Checks the server images that test/e2e/lib.sh pins against Docker Hub, and
# lists each one that has a newer release in its line.
#
# Each pin in lib.sh reads
#
#     image_NN=REPO@sha256:DIGEST # TAG [track:PREFIX] [eol:TEXT] [ee:needed]
#
# TAG is the pinned Docker Hub tag, such as 7.2.0.23 or 6.4.0.34_1. The line
# is the tags that start with PREFIX: by default the tag's first three parts
# (7.2.0 tracks 7.2.0.*), or a shorter one such as track:8.2 to follow the
# newest minor release of 8.2. eol says when the line stops getting releases:
# eol:ended skips the pin, and a date, such as eol:2027-04, is only shown.
#
# For an Enterprise pin (aerospike-server-enterprise), it also says when the
# CE image (aerospike-server) has a release at least as new, so the pin can
# move to CE, unless the pin says ee:needed: a test that needs Enterprise
# features, such as TLS.
#
# usage: check_images.py [--update] [--markdown FILE] [LIB_SH]
#
#   --update         rewrite LIB_SH with the newer tags and their digests
#   --markdown FILE  also write the findings to FILE, as a Markdown list
#
# Exits with code 0 if every pin is current, 1 if any has a newer release
# (after --update too), and 2 on an error.

import json
import re
import sys
import urllib.parse
import urllib.request

HUB = "https://hub.docker.com/v2/repositories/{repo}/tags?page_size=100&name={name}"
TOKEN = ("https://auth.docker.io/token?service=registry.docker.io"
         "&scope=repository:{repo}:pull")
MANIFEST = "https://registry-1.docker.io/v2/{repo}/manifests/{tag}"
INDEX_TYPES = ", ".join([
    "application/vnd.oci.image.index.v1+json",
    "application/vnd.docker.distribution.manifest.list.v2+json",
    "application/vnd.oci.image.manifest.v1+json",
    "application/vnd.docker.distribution.manifest.v2+json",
])
CE_REPO = "aerospike/aerospike-server"
EE_REPO = "aerospike/aerospike-server-enterprise"

PIN = re.compile(r"^(?P<lead>\s*(?P<var>image_\w+)=)(?P<repo>[\w./-]+)@"
                 r"(?P<digest>sha256:[0-9a-f]{64})(?P<pad>\s*)#\s*(?P<tag>\S+)"
                 r"(?P<rest>.*)$")
TAG = re.compile(r"^(\d+)\.(\d+)\.(\d+)\.(\d+)(?:_(\d+))?$")


def tag_key(tag):
    m = TAG.match(tag)

    if m is None:
        return None

    return tuple(int(g or 0) for g in m.groups())


def get_json(url):
    req = urllib.request.Request(url)

    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.load(resp)


def tags(repo, prefix):
    """The tags of repo that start with prefix and look like A.B.C.D[_N]."""
    out = []
    url = HUB.format(repo=repo, name=urllib.parse.quote(prefix))

    while url:
        page = get_json(url)

        for t in page.get("results", []):
            name = t["name"]

            if name.startswith(prefix) and tag_key(name) is not None:
                out.append(name)

        url = page.get("next")

    return out


def newest(repo, prefix):
    found = tags(repo, prefix)
    return max(found, key=tag_key) if found else None


def digest(repo, tag):
    token = get_json(TOKEN.format(repo=repo))["token"]
    req = urllib.request.Request(MANIFEST.format(repo=repo, tag=tag),
                                 method="HEAD",
                                 headers={"Authorization": "Bearer " + token,
                                          "Accept": INDEX_TYPES})

    with urllib.request.urlopen(req, timeout=30) as resp:
        found = resp.headers.get("Docker-Content-Digest") or ""

    # It goes into lib.sh, which every e2e script sources.
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", found):
        raise ValueError(f"{repo}:{tag} has no valid digest: {found!r}")

    return found


def option(rest, key):
    m = re.search(r"\b" + key + r":(\S+)", rest)
    return m.group(1) if m else None


def main(argv):
    update = False
    markdown = None
    lib = "test/e2e/lib.sh"
    args = argv[1:]

    while args:
        a = args.pop(0)

        if a == "--update":
            update = True
        elif a == "--markdown" and args:
            markdown = args.pop(0)
        elif a.startswith("-"):
            print("usage: check_images.py [--update] [--markdown FILE] "
                  "[LIB_SH]", file=sys.stderr)
            return 2
        else:
            lib = a

    lines = open(lib).read().split("\n")
    findings = []
    n_pins = 0

    for i, line in enumerate(lines):
        m = PIN.match(line)

        if m is None:
            continue

        n_pins += 1
        var, repo, tag, rest = m["var"], m["repo"], m["tag"], m["rest"]
        key = tag_key(tag)

        if key is None:
            print(f"{var}: can't read tag {tag}", file=sys.stderr)
            return 2

        prefix = option(rest, "track") or ".".join(tag.split(".")[:3])
        prefix = prefix.rstrip(".") + "."
        eol = option(rest, "eol")

        if eol == "ended":
            print(f"{var}: {repo} {tag}, end of life, not checked")
            continue

        latest = newest(repo, prefix)
        note = f" (releases until {eol})" if eol else ""

        if latest is None:
            print(f"{var}: no {repo} tags start with {prefix}", file=sys.stderr)
            return 2

        if tag_key(latest) > key:
            new_digest = digest(repo, latest)
            findings.append(f"`{var}`: {repo} {tag} -> **{latest}**{note}, "
                            f"`{new_digest}`")

            if update:
                lines[i] = (f"{m['lead']}{repo}@{new_digest}{m['pad']}# "
                            f"{latest}{rest}")
        else:
            print(f"{var}: {repo} {tag} is the newest {prefix}*{note}")

        if repo == EE_REPO and option(rest, "ee") != "needed":
            ce = newest(CE_REPO, prefix)

            if ce is not None and tag_key(ce) >= tag_key(latest):
                findings.append(f"`{var}`: CE image {CE_REPO}:{ce} is out; "
                                f"move the pin from Enterprise to CE")

    if n_pins == 0:
        print(f"no image pins found in {lib}", file=sys.stderr)
        return 2

    for f in findings:
        print(f.replace("`", "").replace("**", ""))

    if update and findings:
        open(lib, "w").write("\n".join(lines))
        print(f"updated {lib}; run make e2e")

    if markdown is not None:
        with open(markdown, "w") as out:
            out.write("".join(f"- {f}\n" for f in findings))

    return 1 if findings else 0


if __name__ == "__main__":
    try:
        sys.exit(main(sys.argv))
    except (OSError, ValueError, KeyError) as e:
        print(f"check_images.py: {e}", file=sys.stderr)
        sys.exit(2)
