"""Translate Lighthouse grants into the warehouse engine's building and specialty names."""

BUILDINGS = {**{c: c + "楼" for c in "ABCDEH"}, "110": "110站"}
SPECIALTIES = {"电气", "暖通", "弱电", "消防", "EHS", "土建"}


def bounded_buildings(scopes):
    allowed = set(scopes)
    return [name for code, name in BUILDINGS.items() if "ALL" in allowed or code in allowed]


def stocktake_specialties(profile):
    from lan_bitable_template_portal.module_access import engineer_professions

    specialties = engineer_professions(profile)
    if specialties is None:
        return None
    aliases = {"安全": "EHS", "安全与环境": "EHS"}
    values = {aliases.get(s.upper(), s.upper()) for s in specialties}
    return sorted(values & SPECIALTIES)
