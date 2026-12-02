"""Assemble the stocktake-only runtime from the frozen 173000 installed-release artifact."""
import argparse
import hashlib
import json
from pathlib import Path, PurePosixPath
import posixpath
import re
import shutil
import stat
import zipfile

RELEASE_SHA = "62f7fac73ab9087c7c19472b06950d89df009439ef95c6de2a8c2ac8429fc75b"
RELEASE_ID = "nantong-safe-full-runtime-hotfix-20261201-173000"
PREFIX = "dist/server/modules/inventory-management/"
ROOTS = [
    *(PREFIX + "inventory-stocktake" + suffix + ".js" for suffix in (
        ".service", ".source", ".store", ".rules", "-bulk.service", "-generation.service",
        "-photo.service", "-results.gateway", "-results.sync", "-reminder.service",
    )),
    PREFIX + "inventory-inbound-photo.service.js",
    PREFIX + "inventory-workflow.gateway.js",
    "dist/server/modules/purchase-inventory/purchase-application.service.js",
    "dist/server/modules/inventory-outbound-approval/inventory-outbound-approval.gateway.js",
    "dist/server/modules/inventory-outbound-approval/inventory-warehouse-role-directory.js",
]
REQUIRE = re.compile(r"""require\((["'])([^"']+)\1\)""")
MODULES = {"@nestjs/axios", "@nestjs/common", "express", "multer", "form-data", "playwright-core", "reflect-metadata", "rxjs", "tslib"}
REMINDER = PREFIX + "inventory-stocktake-reminder.model.js"


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def digest_file(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def assert_physical(path):
    properties = path.lstat()
    require(not stat.S_ISLNK(properties.st_mode)
            and not (getattr(properties, "st_file_attributes", 0) & 0x400),
            f"runtime package contains a link: {path.name}")


def compiled_files(read, expected):
    pending, checked = list(ROOTS), {}
    while pending:
        name = pending.pop()
        if name in checked:
            continue
        require(name in expected and name.startswith(("dist/server/", "dist/shared/")), "module reference escaped the frozen runtime")
        data = read(name)
        proof = expected[name]
        require(len(data) == proof["size"] and hashlib.sha256(data).hexdigest() == proof["sha256"],
                f"active release bytes do not match: {name}")
        checked[name] = data
        if not name.endswith(".js"):
            continue
        for _, request in REQUIRE.findall(data.decode("utf8")):
            if not request.startswith("."):
                continue
            joined = posixpath.normpath(posixpath.join(posixpath.dirname(name), request))
            path = next((candidate for candidate in (joined, joined+".js", joined+".json", joined+"/index.js") if candidate in expected), None)
            require(path is not None, f"frozen dependency missing in {name}: {request}")
            pending.append(path)
    return checked


def packages(source):
    def resolve(name, parent):
        while parent.is_relative_to(source.parent):
            if parent.name != "node_modules":
                path = parent / "node_modules" / name
                if path.is_relative_to(source) and (path / "package.json").is_file():
                    return path
            if parent == source.parent:
                break
            parent = parent.parent
        return None

    pending = [(name, source.parent, True) for name in sorted(MODULES)]
    seen = {}
    while pending:
        name, parent, required = pending.pop()
        folder = resolve(name, parent)
        if folder is None:
            require(not required, f"required production library missing: {name}")
            continue
        if folder in seen:
            continue
        assert_physical(folder)
        metadata = json.loads((folder / "package.json").read_text(encoding="utf-8-sig"))
        require(metadata.get("name") == name, f"resolved dependency has the wrong name: {name}")
        seen[folder] = metadata.get("version")
        for dependency in metadata.get("dependencies", {}):
            pending.append((dependency, folder, dependency not in metadata.get("optionalDependencies", {})))
        for dependency in metadata.get("optionalDependencies", {}):
            pending.append((dependency, folder, False))
        for dependency in metadata.get("peerDependencies", {}):
            pending.append((dependency, folder, False))
    return seen


def lighthouse_deep_link(compiled):
    pathname = b"/inventory-management" + bytes([96])
    query = b"{ view: 'stocktake', action: 'execute', scope, month: sheet.month, building: sheet.building }"
    require(compiled.count(pathname) == compiled.count(query) == 1, "unexpected frozen reminder link")
    return compiled.replace(pathname, b"/stocktake" + bytes([96])).replace(
        query, b"{ scope: scope === 'sample' ? 'focus' : 'review', month: sheet.month, building: sheet.building, filter: 'pending' }")


def materialize(files, source_modules, output, node_path, provenance):
    modules = packages(source_modules)
    output.mkdir(parents=True)
    for name, data in files.items():
        destination = output.joinpath(*PurePosixPath(name).parts)
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(data)
    for folder in sorted(modules):
        for entry in folder.rglob("*"):
            relative = entry.relative_to(folder)
            if "node_modules" in relative.parts:
                continue
            assert_physical(entry)
            if entry.is_file():
                target = output / "node_modules" / folder.relative_to(source_modules) / relative
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(entry, target)
    if node_path:
        shutil.copyfile(node_path, output / "node.exe")
    proof = {
        **provenance,
        "compiledFiles": {name: hashlib.sha256(blob).hexdigest() for name, blob in sorted(files.items())},
        "packages": {path.relative_to(source_modules).as_posix(): modules[path] for path in sorted(modules)},
        "bundledNode": bool(node_path),
    }
    (output / "runtime-proof.json").write_text(json.dumps(proof, indent=2) + "\n", encoding="utf-8")
    return proof


def build(inner, source_modules, output, node_path):
    require(digest_file(inner) == RELEASE_SHA, "173000 release archive SHA-256 differs")
    with zipfile.ZipFile(inner) as archive:
        manifest = json.loads(archive.read("hotfix-manifest.json"))
        require(manifest["packageId"] == RELEASE_ID, "unexpected release")
        files = compiled_files(archive.read, {entry["path"]: entry for entry in manifest["payloadFiles"]})
    original_reminder = hashlib.sha256(files[REMINDER]).hexdigest()
    files[REMINDER] = lighthouse_deep_link(files[REMINDER])
    if node_path:
        require(digest_file(node_path) == manifest["buildNodeSha256"], "bundled Node binary does not match the release")
    return materialize(files, source_modules, output, node_path, {
        "releaseId": RELEASE_ID,
        "archiveSha256": RELEASE_SHA,
        "lighthouseBindings": {"reminderUrl": {"path": REMINDER, "sourceSha256": original_reminder}},
    })


def build_from_source(dist, fingerprint, source_modules, output, node_path):
    require(re.fullmatch(r"[0-9a-f]{64}", fingerprint or ""), "invalid development source fingerprint")
    expected = {}
    for path in dist.rglob("*"):
        if path.is_file() and path.suffix in {".js", ".json"}:
            assert_physical(path)
            name = "dist/" + path.relative_to(dist).as_posix()
            expected[name] = {"size": path.stat().st_size, "sha256": digest_file(path)}
    files = compiled_files(lambda name: dist.joinpath(*PurePosixPath(name).parts[1:]).read_bytes(), expected)
    return materialize(files, source_modules, output, node_path, {
        "releaseId": "lighthouse-stocktake-" + fingerprint[:16],
        "sourceReleaseId": RELEASE_ID,
        "sourceFingerprint": fingerprint,
    })


def seal_runtime(directory, package):
    require(not package.exists(), "the runtime package already exists")
    with zipfile.ZipFile(package, "x", compression=zipfile.ZIP_DEFLATED, compresslevel=6) as archive:
        for path in sorted(directory.rglob("*")):
            assert_physical(path)
            if path.is_file():
                info = zipfile.ZipInfo(path.relative_to(directory).as_posix(), (2026, 1, 1, 0, 0, 0))
                info.compress_type = zipfile.ZIP_DEFLATED
                info.external_attr = 0o100644 << 16
                with path.open("rb") as source, archive.open(info, "w") as packed:
                    shutil.copyfileobj(source, packed)
    return digest_file(package)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--archive", type=Path)
    mode.add_argument("--source-dist", type=Path)
    parser.add_argument("--build-fingerprint")
    parser.add_argument("--node-modules", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--node-exe", type=Path)
    parser.add_argument("--bundle", type=Path, help="optional portable ZIP without launcher or credentials")
    args = parser.parse_args()
    if args.archive:
        proof = build(args.archive, args.node_modules.absolute(), args.output, args.node_exe)
    else:
        proof = build_from_source(args.source_dist, args.build_fingerprint,
                                  args.node_modules.absolute(), args.output, args.node_exe)
    report = {"releaseId": proof["releaseId"], "compiledFiles": len(proof["compiledFiles"]),
              "packages": len(proof["packages"]), "bundledNode": proof["bundledNode"]}
    if args.bundle:
        report["archive"] = args.bundle.name
        report["sha256"] = seal_runtime(args.output, args.bundle)
        report["bytes"] = args.bundle.stat().st_size
        with args.bundle.with_suffix(".proof.json").open("x", encoding="utf-8") as output:
            output.write(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report))
