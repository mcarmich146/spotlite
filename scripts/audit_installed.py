"""Audit every installed third-party distribution in a verified wheel test environment."""
import argparse
from hashlib import sha256
from importlib.metadata import distributions
import json
from pathlib import Path
import subprocess
import sys
from urllib.parse import unquote, urlsplit

from packaging.utils import canonicalize_name
from packaging.version import Version


def inventory(wheel):
    installed = {}
    first_party = None
    for dist in distributions():
        raw_name = dist.metadata["Name"]
        if not raw_name or not dist.version:
            raise RuntimeError("Distribution is missing name/version metadata")
        name = canonicalize_name(raw_name, validate=True)
        version = str(Version(dist.version))
        if name in installed:
            raise RuntimeError(f"Duplicate distribution: {name}")
        installed[name] = version
        direct = dist.read_text("direct_url.json")
        if name == "spotlite":
            first_party = json.loads(direct) if direct else {}
        elif direct:
            raise RuntimeError(f"Unexpected direct-source third-party distribution: {name}")
    pip_list = json.loads(subprocess.check_output(
        [sys.executable, "-m", "pip", "list", "--format=json"], text=True
    ))
    listed = {canonicalize_name(row["name"], validate=True): str(Version(row["version"]))
              for row in pip_list}
    if len(listed) != len(pip_list) or listed != installed:
        raise RuntimeError("Installed distribution inventory disagrees with pip list")
    if not first_party or "spotlite" not in installed:
        raise RuntimeError("First-party Spotlite wheel is missing")
    digest = sha256(wheel.read_bytes()).hexdigest()
    archive = first_party.get("archive_info", {})
    source = urlsplit(first_party.get("url", ""))
    if (source.scheme != "file" or source.netloc or Path(unquote(source.path)).resolve() != wheel.resolve()
            or archive.get("hashes", {}).get("sha256") != digest
            or first_party.get("dir_info")):
        raise RuntimeError("Installed Spotlite is not the exact non-editable CI wheel")
    del installed["spotlite"]
    if not installed or not {"pip", "pip-audit", "bandit"}.issubset(installed):
        raise RuntimeError("Third-party audit inventory is unexpectedly incomplete")
    return installed


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    subprocess.run([sys.executable, "-m", "pip", "check"], check=True)
    records = inventory(args.wheel)
    args.output.write_text("".join(f"{key}=={value}\n" for key, value in sorted(records.items())),
                           encoding="utf-8")
    print(f"Auditing all {len(records)} installed third-party distributions; "
          "only the exact unpublished first-party wheel is excluded.", flush=True)
    subprocess.run([sys.executable, "-m", "pip_audit", "--strict", "--no-deps",
                    "--disable-pip", "-r", str(args.output)], check=True)


if __name__ == "__main__":
    main()
