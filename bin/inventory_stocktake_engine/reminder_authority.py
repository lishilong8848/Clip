"""Build short-lived stocktake reminder routing from explicit Lighthouse warehouse duties."""
import json
import os
from pathlib import Path
import re
import tempfile
import time
from .stocktake_authority import BUILDINGS, bounded_buildings, stocktake_specialties
OPEN_ID = re.compile(r"ou_[A-Za-z0-9_-]{1,124}\Z")
APP_ID = re.compile(r"cli_[A-Za-z0-9_]{1,124}\Z")
MAX_BYTES = 256 * 1024
TTL_MS = 70_000
READ_MODULES = frozenset({"inventory_stocktake", "inventory_stocktake_read"})


def _unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate key in stocktake warehouse responsibility configuration")
        result[key] = value
    return result


def build_reminder_roster(auth, seed, app_id, now_ms):
    """Only explicit responsible people with a current stocktake read grant may receive."""
    if not isinstance(app_id, str) or not APP_ID.fullmatch(app_id) or auth.current_feishu_app_id() != app_id:
        raise ValueError("Stocktake robot must match the current Lighthouse identity application")
    if not isinstance(seed, dict) or seed.get("appId") != app_id:
        raise ValueError("Warehouse responsibility configuration is not bound to this robot")
    source = seed.get("warehouseResponsibleByBuilding")
    if not isinstance(source, dict) or len(source) > len(BUILDINGS):
        raise ValueError("Warehouse responsibility needs explicit per-building records")

    allowed = {}
    principals = {}
    duty_by_person = {}
    for raw_code, recipients in source.items():
        building = BUILDINGS.get(raw_code, raw_code)
        if building not in BUILDINGS.values() or building in allowed:
            raise ValueError("Unknown or duplicate stocktake building")
        if (not isinstance(recipients, list) or len(recipients) > 100
                or any(not isinstance(value, str) or not OPEN_ID.fullmatch(value) for value in recipients)
                or len(set(recipients)) != len(recipients)):
            raise ValueError("Invalid explicit stocktake responsibility list")
        allowed[building] = []
        for person in recipients:
            duty_by_person.setdefault(person, []).append(building)

    for person, duties in sorted(duty_by_person.items()):
        if auth.directory_block_reason(person):
            continue
        profile = auth.account_profile(person)
        if not isinstance(profile, dict) or profile.get("enabled") is not True:
            continue
        modules = profile.get("modules")
        if not isinstance(modules, (list, tuple, set, frozenset)) or READ_MODULES.isdisjoint(modules):
            continue
        buildings = [name for name in bounded_buildings(auth.scopes_for_open_id(person)) if name in duties]
        specialties = stocktake_specialties(profile)
        if not buildings or specialties == []:
            continue
        for building in buildings:
            allowed[building].append(person)
        principal = {
            "accountId": person, "role": "building_admin",
            "purchaseBuilding": buildings[0], "buildings": buildings,
            "effectiveAuthorization": {
                "mode": "independent",
                "baseline": {"nativeRole": None, "pages": [], "rules": [{
                    "id": "stocktake-reminder", "effect": "allow", "module": "stocktake",
                    "actions": ["read"], "buildings": buildings, "specialties": specialties,
                }]},
                "overrides": {"rules": [], "allowPages": [], "denyPages": []},
            },
        }
        principals[person] = principal
    return {
        "schemaVersion": 1, "appId": app_id, "generatedAt": now_ms, "expiresAt": now_ms + TTL_MS,
        "principals": principals, "warehouseResponsibleByBuilding": allowed,
    }


def _write_atomic(path, data):
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    blob = json.dumps(data, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    if len(blob) > MAX_BYTES:
        raise ValueError("Stocktake recipient snapshot exceeds its size limit")
    temporary = tempfile.NamedTemporaryFile(dir=path.parent, prefix=".stocktake-authority-", delete=False)
    candidate = Path(temporary.name)
    try:
        with temporary:
            temporary.write(blob)
            temporary.flush()
            os.fsync(temporary.fileno())
        os.replace(candidate, path)
    finally:
        candidate.unlink(missing_ok=True)


def refresh_reminder_roster(auth, seed_path, snapshot_path, app_id, *, now_ms=None):
    """Replace the private snapshot; known validation failure removes all recipients."""
    now_ms = int(time.time() * 1000) if now_ms is None else now_ms
    snapshot = Path(snapshot_path)
    seed = Path(seed_path) if seed_path else None
    if seed is not None and seed.resolve() == snapshot.resolve():
        raise ValueError("Stocktake input and output files must differ")
    try:
        if seed is None:
            raise FileNotFoundError("Stocktake warehouse responsibility is not configured")
        with seed.open("rb") as source:
            raw = source.read(MAX_BYTES + 1)
        if len(raw) > MAX_BYTES:
            raise ValueError("Stocktake warehouse responsibility is too large")
        roster = build_reminder_roster(auth, json.loads(raw.decode("utf-8-sig"), object_pairs_hook=_unique_pairs), app_id, now_ms)
        _write_atomic(snapshot, roster)
    except Exception as failure:
        # Replace any previously usable routing. A blocked snapshot cannot be used even within the previous TTL.
        _write_atomic(snapshot, {
            "schemaVersion": 1, "appId": app_id, "generatedAt": now_ms, "expiresAt": now_ms,
            "principals": {}, "warehouseResponsibleByBuilding": {},
        })
        if isinstance(failure, FileNotFoundError):
            return {"state": "unconfigured", "recipients": 0, "buildings": 0}
        raise
    return {"state": "ready", "recipients": len(roster["principals"]),
            "buildings": sum(bool(values) for values in roster["warehouseResponsibleByBuilding"].values())}
