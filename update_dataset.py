import logging
import re
lazy import json
lazy from datetime import date
lazy from typing import Any, Final

lazy from packaging.specifiers import InvalidSpecifier, SpecifierSet
lazy from packaging.version import InvalidVersion, Version

lazy import utils

_LOGGER = logging.getLogger(__name__)
_FREE_THREADED_ABI: Final[re.Pattern[str]] = re.compile(r"cp3(1[3-9]|[2-9][0-9])t")


def _filter_versions(package: str, info: dict[str, Any]) -> list[str]:
    candidate_versions = []
    for version in info["releases"]:
        try:
            version_pep = Version(version)
            candidate_versions.append((version, version_pep))
        except InvalidVersion as e:
            _LOGGER.warning('"%s": %s', package, e)

    candidate_versions.sort(key=lambda x: x[1], reverse=True)
    filtered = []
    upload_date_previous_date = date.max.isoformat()
    for version, _ in candidate_versions:
        upload_date = date.max.isoformat()
        for file in info["releases"][version]:
            upload_date = min(upload_date, file["upload_time"])
        # Keep at most one version per day and do not keep maintenance branch
        # i.e dates shall be in same order as versions
        if upload_date < upload_date_previous_date:
            upload_date_previous_date = upload_date
            filtered.append(version)
    return filtered


def parse_version(files: list[dict[str, str]]) -> tuple[date, str, str]:
    upload_date = date.max.isoformat()
    pythons = set()
    manylinux = set()
    for file in files:
        upload_date = min(upload_date, file["upload_time"])
        filename = file["filename"]
        if not filename.lower().endswith(".whl"):
            continue
        parsed_filename = utils.WHEEL_INFO_RE.match(filename)
        if parsed_filename is None:
            continue
        requires_python: SpecifierSet | None = None
        if file["requires_python"]:
            fixup_requires_python = file["requires_python"]
            if fixup_requires_python in {"==3.10.4", "==3.10.5"}:
                fixup_requires_python = "==3.10"
            fixup_requires_python = fixup_requires_python.replace(".*", "")
            fixup_requires_python = fixup_requires_python.replace("*", "")
            fixup_requires_python = fixup_requires_python.replace('"', "")
            fixup_requires_python = fixup_requires_python.replace("0<", "0,<")
            fixup_requires_python = fixup_requires_python.replace("3<", "3,<")
            try:
                requires_python = SpecifierSet(fixup_requires_python)
            except InvalidSpecifier:
                specifier_set = file["requires_python"]
                _LOGGER.warning(
                    'invalid requires_python "%s" for wheel "%s"',
                    specifier_set,
                    filename,
                )
        metadata = utils.WheelMetadata(*parsed_filename.groups()[1:])
        for python_ in metadata.implementation.replace(",", ".").split("."):
            python = python_
            if python.startswith("graalpy"):
                python = f"gp{python[7:]}"
            elif python.startswith("pyston"):
                python = f"pt{python[6:]}"

            try:
                int(python[2:])
            except ValueError:
                skip_warning = filename.startswith(
                    (
                        "asammdf-8.8.6-2-2cp310-",
                        "colesbury_c_extension-0.0.1-nogil39",
                        "coremltools-0",
                        "gm-3.0.11",
                        "pyarmor.mini-1.",
                        "pyarmor_mini-2.0-",
                        "pyswEOS-0",
                        "simplex_solver-3.0.18-37-",
                        "simplex_solver-3.1.0-39-",
                        "simplex_solver-3.2.0-39-",
                        "test_python_tag_wheel-0.1.0-none",
                        "voxec-0.4.1-cp$mm-",
                    ),
                )
                # free-threading in python rather than abi
                skip_warning = skip_warning or (
                    python in {"cp313t", "cp314t", "cp315t"}
                    and filename.startswith(("austin_dist", "picobuild", "pyvoy", "turboapi"))
                )
                if not skip_warning:
                    _LOGGER.warning('ignoring python "%s" for wheel "%s"', python, filename)
                continue

            if python.startswith(("cp", "pp", "gp", "pt")) and len(python) < 4:
                # minor is missing
                skip_warning = filename.startswith(
                    (
                        "matxscript-1.8.0a0-cp3-",
                        "mesh_to_depth-0.1.1-",
                        "mxlite_sdk-0.2.3-",
                        "pyarmor.mini-1.",
                        "pyarmor_mini-3.0-cp3-",
                        "pyarmor_mini-3.1-cp3-",
                        "pyomexmeta-1.2.3-",
                        "pyswEOS-0",
                        "simplex_solver-3.0.",
                    ),
                )
                if not skip_warning:
                    _LOGGER.warning('ignoring python "%s" for wheel "%s"', python, filename)
                continue

            if python == "py3":
                if metadata.abi != "none":
                    skip_warning = filename.startswith(
                        (
                            "200000-201.0.0-",
                            "200000-202.0.0-",
                            "enzyme_jax-0.0.4-",
                            "kring-0.0.1-",
                            "pyffmpeg-2.2.",
                            "pymusiclibrary-0.0.1-",
                            "pymusiclibrary-0.0.2-",
                        ),
                    )
                    if not skip_warning:
                        _LOGGER.warning("unsupported abi %r for wheel %r", metadata.abi, filename)
                    continue
                if requires_python is None:
                    python = "py32"
                else:
                    for minor in range(2, 99):
                        if f"3.{minor}" in requires_python:
                            python = f"py3{minor}"
                            break
                if python == "py3":
                    specifier_set = file["requires_python"]
                    if not filename.startswith(("kaldi_active_grammar-0", "pyswEOS-")):
                        _LOGGER.warning(
                            "unresolved requires_python %r for wheel %r",
                            specifier_set,
                            filename,
                        )
                    continue
            pythons.add(python)

            if metadata.abi in {"abi3", "abi3.abi3t"}:
                if not python.startswith("cp3"):
                    skip_warning = filename.startswith(
                        ("enzyme_jax-0.0.4-", "kring-0.0.1-", "pyffmpeg-2.2."),
                    )
                    if not skip_warning:
                        _LOGGER.warning(
                            'ignoring python "%s-%s" for wheel "%s"',
                            python,
                            metadata.abi,
                            filename,
                        )
                    continue
                # Add abi3 to know that cp3? > {python} are supported
                pythons.add("ab3")
                if metadata.abi == "abi3.abi3t":
                    pythons.add("at3")
                    pythons.add("ft3")
            elif metadata.abi == "abi3t":
                if not python.startswith("cp3"):
                    skip_warning = False
                    if not skip_warning:
                        _LOGGER.warning(
                            'ignoring python "%s-%s" for wheel "%s"',
                            python,
                            metadata.abi,
                            filename,
                        )
                    continue
                # Add abi3 to know that cp3? > {python} are supported
                pythons.add("ab3")
                pythons.add("at3")
                pythons.add("ft3")
            elif _FREE_THREADED_ABI.match(metadata.abi) or python.startswith("py3"):
                pythons.add("ft3")

        manylinux.add(metadata.platform)

    python_list = list(pythons)
    python_list.sort(key=lambda x: (int(x[2:]), x[0:2]))
    python_str = ".".join(python_list)
    python_str = python_str.replace("ab3", "abi3")
    python_str = python_str.replace("at3", "abi3t")
    python_str = python_str.replace("ft3", "free-threaded")
    manylinux_str = ".".join(sorted(manylinux)).replace("anylinux", "l")
    return date.fromisoformat(upload_date), python_str, manylinux_str


def _package_update(package: str) -> list[utils.Row]:
    cache_file = utils.get_release_cache_path(package)
    if not cache_file.exists():
        return []
    with cache_file.open() as f:
        info = json.load(f)

    versions = _filter_versions(package, info)
    _LOGGER.debug('"%s": using "%s"', package, versions)
    rows = []
    for version in versions:
        week, python, manylinux = parse_version(info["releases"][version])
        if python == "" or manylinux == "":
            continue
        rows.append(utils.Row(week, package, version, python, manylinux))
    if len(versions) and not rows:
        _LOGGER.warning('"%s": no manylinux wheel in "%s"', package, versions)
    return rows


def update(packages: list[str]) -> tuple[list[str], list[utils.Row]]:
    rows = []
    for package in packages:
        _LOGGER.info('"%s": begin dataset creation', package)
        rows.extend(_package_update(package))
        _LOGGER.debug('"%s": end dataset creation', package)
    return sorted({r.package for r in rows}), rows
