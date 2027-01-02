"""Build Kaflag release archives from the repository root with Python 3.9+ and Go."""

import argparse
import hashlib
import os
from pathlib import Path
import re
import shutil
import subprocess
import tarfile
import tempfile
import zipfile
from datetime import datetime, timezone


TARGETS = ("linux/amd64", "linux/arm64", "darwin/amd64", "darwin/arm64", "windows/amd64")
APP = "github.com/JoelShajan/kaflag/internal/app"


def release_version(value):
    if not re.fullmatch(r"v1\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-rc\.[1-9][0-9]*)?", value):
        raise argparse.ArgumentTypeError("expected a version such as v1.0.0 or v1.0.0-rc.1")
    return value


def go(*args, **settings):
    env = {**os.environ, "CGO_ENABLED": "0", **settings}
    return subprocess.check_output(["go", *args], env=env)


def build(target, version, revision, date, out):
    system, arch = target.split("/")
    settings = {"GOOS": system, "GOARCH": arch}
    name = f"kaflag_{version}_{system}_{arch}"
    windows = system == "windows"
    print(f"Building {name}", flush=True)
    with tempfile.TemporaryDirectory() as temp:
        root = Path(temp) / name
        root.mkdir()
        binary = root / ("kaflag.exe" if windows else "kaflag")
        flags = f"-s -w -X {APP}.Version={version} -X {APP}.BuildDate={date} -X {APP}.Revision={revision}"
        go("build", "-trimpath", "-buildvcs=false", "-ldflags", flags,
           "-o", str(binary), "./cmd/kaflag", **settings)
        binary.chmod(0o755)
        for file in ("LICENSE", "config.example.yaml"):
            shutil.copyfile(file, root / file)
        notices = go("run", "./scripts/notices.go", system, arch)
        (root / "THIRD_PARTY_NOTICES.txt").write_bytes(notices)
        info = go("version", "-m", str(binary))
        if b"\n" not in info or f"GOARCH={arch}".encode() not in info or f"GOOS={system}".encode() not in info:
            raise RuntimeError(f"Unexpected build information for {target}")
        (root / "BUILD.txt").write_bytes(
            f"{version}\n{revision}\n{date}\n".encode()
            + go("env", "GOVERSION") + info.split(b"\n", 1)[1])
        archive = out / (name + (".zip" if windows else ".tar.gz"))
        if windows:
            with zipfile.ZipFile(archive, "w", compression=zipfile.ZIP_DEFLATED) as z:
                for file in sorted(root.iterdir()):
                    z.write(file, f"{name}/{file.name}")
        else:
            with tarfile.open(archive, "w:gz") as tar:
                tar.add(root, arcname=name, filter=portable)
        return archive


def portable(member):
    member.uid = member.gid = 0
    member.uname = member.gname = ""
    return member


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("version", type=release_version, help="v1.0.0 or v1.0.0-rc.1")
    parser.add_argument("--check-version", action="store_true", help="validate the version and exit")
    parser.add_argument("--out", default="dist", type=Path)
    args = parser.parse_args()
    if args.check_version:
        return
    if subprocess.check_output(["git", "status", "--porcelain"]):
        parser.error("build from a clean checkout")
    revision = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    date = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    args.out.mkdir(parents=True, exist_ok=True)
    if any(args.out.iterdir()):
        parser.error("choose an empty output directory")
    archives = [build(t, args.version, revision, date, args.out) for t in TARGETS]
    sums = "".join(f"{hashlib.sha256(p.read_bytes()).hexdigest()}  {p.name}\n" for p in archives)
    (args.out / "SHA256SUMS").write_bytes(sums.encode())
    (args.out / "BUILD_DATE").write_text(date + "\n", encoding="ascii")


if __name__ == "__main__":
    main()
