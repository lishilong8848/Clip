"""Extract one release-addressed, verified offline runtime to a private cache."""
import argparse
from hashlib import file_digest, sha256
import json
from pathlib import Path
import re
import shutil
import stat
import tempfile
import zipfile


def validate(condition, reason):
    if not condition:
        raise RuntimeError(reason)


def unpack(archive_path, expected, cache):
    validate(re.fullmatch(r"[a-f0-9]{64}", expected), "invalid runtime package SHA-256")
    cache = cache.absolute()
    cache.mkdir(mode=0o700, parents=True, exist_ok=True)
    validate(cache.resolve() == cache, "runtime cache may not resolve through another path")
    target = cache / expected
    if target.exists():
        validate(target.resolve() == target, "cached runtime is not a physical directory")
        validate((target / "archive-sha256").read_text(encoding="ascii").strip() == expected,
                 "cached engine package marker differs")
        return target
    with archive_path.open("rb") as package:
        validate(file_digest(package, "sha256").hexdigest() == expected, "wrong runtime package bytes")
        package.seek(0)
        with zipfile.ZipFile(package) as zipped, tempfile.TemporaryDirectory(prefix="unpack-", dir=cache) as stage_name:
            stage = Path(stage_name)
            validate(stage.resolve().parent == cache, "temporary path escaped private runtime cache")
            payload = stage / "payload"
            payload.mkdir(mode=0o700)
            names = set()
            members = zipped.infolist()
            validate(len(members) <= 12000 and sum(info.file_size for info in members) <= 220 * 1024 * 1024,
                     "runtime archive exceeds expected size")
            for info in members:
                name = info.filename
                parts = name.split("/")
                validate(name.casefold() not in names and "\\" not in name and ":" not in name and
                         all(part and part.rstrip(" .") == part and part not in {".",".."} for part in parts) and
                         not info.is_dir() and not stat.S_ISLNK(info.external_attr >> 16),
                         "unsafe or duplicate runtime package entry")
                validate(name == "runtime-proof.json" or name == "node.exe" or
                         name.startswith(("dist/server/", "dist/shared/", "node_modules/")),
                         "runtime archive contains an unexpected entry")
                names.add(name.casefold())
                destination = payload.joinpath(*parts)
                destination.parent.mkdir(parents=True, exist_ok=True)
                with destination.open("xb") as output, zipped.open(info) as source:
                    while chunk := source.read(1024 * 1024):
                        output.write(chunk)
            proof = json.loads((payload/"runtime-proof.json").read_text(encoding="utf8"))
            for name, digest in proof["compiledFiles"].items():
                validate(name.casefold() in names and sha256(payload.joinpath(*name.split("/")).read_bytes()).hexdigest() == digest,
                         "compiled runtime does not match its provenance")
            (payload/"archive-sha256").write_text(expected + "\n", encoding="ascii")
            try:
                payload.rename(target)
            except FileExistsError:
                validate((target/"archive-sha256").read_text(encoding="ascii").strip() == expected,
                         "concurrent runtime cache stage did not finish")
    return target


def unpack_released_runtime(package: Path, cache: Path, proof: dict) -> Path:
    archive = package / "engine-runtime-win64.zip"
    expected = proof["sha256"]
    validate(re.fullmatch(r"[a-f0-9]{64}", expected), "invalid runtime package SHA-256")
    source = proof.get("archive_source")
    if not source or (cache / expected).is_dir():
        return unpack(archive, expected, cache)
    if archive.is_file() and archive.stat().st_size == proof["bytes"]:
        with archive.open("rb") as payload:
            matches = file_digest(payload, "sha256").hexdigest() == expected
        if matches:
            return unpack(archive, expected, cache)

    from upload_event_module.services.patch_mirror import download_patch

    cache.mkdir(mode=0o700, parents=True, exist_ok=True)
    validate(cache.resolve() == cache.absolute(), "runtime cache may not resolve through another path")
    with tempfile.TemporaryDirectory(prefix="stocktake-release-", dir=cache) as directory:
        folder = Path(directory)
        previous = download_patch(source, folder / "previous-patch.zip")
        member = source["target_version"] + "_patch_only/bin/inventory_stocktake_engine/" + archive.name
        recovered = folder / archive.name
        with zipfile.ZipFile(previous) as zipped:
            entry = zipped.getinfo(member)
            validate(entry.file_size == proof["bytes"], "wrong runtime package size")
            with zipped.open(entry) as payload, recovered.open("xb") as output:
                shutil.copyfileobj(payload, output, 1024 * 1024)
        return unpack(recovered, expected, cache)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("sha256")
    parser.add_argument("cache", type=Path)
    arguments = parser.parse_args()
    print(unpack(arguments.archive, arguments.sha256, arguments.cache))
