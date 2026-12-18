"""Fail the image build if resolved packages drift from the qualified freeze."""
from importlib.metadata import distributions, version
from pathlib import Path

from packaging.utils import canonicalize_name

expected = {}
for line in Path(__file__).with_name("requirements.lock").read_text().splitlines():
    if line and not line.startswith("#"):
        name, release = line.split("==", 1)
        expected[canonicalize_name(name)] = release
# Superset and superset-core are installed editable in the pinned base.
actual = {canonicalize_name(dist.metadata["Name"]): dist.version
          for dist in distributions() if dist.metadata.get("Name")}
if version("apache-superset") != "6.1.0":
    raise RuntimeError("Superset version drift")
differences = sorted(name for name, release in expected.items() if actual.get(name) != release)
if differences:
    raise RuntimeError("Package version drift: " + ", ".join(differences))
print(f"PASS: {len(expected)} pinned dependency versions")
