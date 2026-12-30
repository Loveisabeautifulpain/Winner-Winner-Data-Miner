"""Compare locks/ with the running runtime and with the files that build it.

read_locks(folder) -> (lock, packages)
runtime_versions(spark, conn, packages) -> dict
    What is really running: Python, Java, Scala, Spark, Go, PostgreSQL, the Kafka
    broker, the Kafka client next to Spark, Python packages and connector jars.
version_differences(lock, packages, actual) -> [text], empty if all agree
source_differences(lock, packages, texts) -> [text]
    Pins that the build files do not contain. The Dockerfile is not mounted in the
    test runtime, so this part runs on the host with the standard library:

    python3 -m infra.compose.runtime_lock

Exit codes: 0 the build files agree with the lock, 2 they do not.
"""

import os
import re
import subprocess
import sys
from importlib import metadata
from pathlib import Path

from infra.compose.release import ReleaseError, file_sha256, load_json

ROOT = Path(__file__).resolve().parents[2]
BUILD_FILES = ("docker/runtime/Dockerfile", "docker/runtime/requirements.txt")
_PIN = re.compile(r"([A-Za-z0-9._-]+)(?:\[[a-z,]+\])?==([0-9][0-9A-Za-z.]*)")


def parse_python_lock(text):
    """{package: version}. Anything but an exact pin is an error."""
    found = {}
    for line in text.splitlines():
        line = line.partition("#")[0].strip()
        if not line:
            continue
        pin = _PIN.fullmatch(line)
        if pin is None or pin[1] in found:
            raise ReleaseError("python.lock needs one exact version per package")
        found[pin[1]] = pin[2]
    if not found:
        raise ReleaseError("python.lock is empty")
    return found


def read_locks(folder=ROOT / "locks"):
    folder = Path(folder)
    return (load_json(folder / "runtime.json"),
            parse_python_lock((folder / "python.lock").read_text("utf-8")))


def runtime_versions(spark, conn, packages):
    import pyspark

    from pipelines.spark.lake import versions

    jars = Path(pyspark.__path__[0]) / "jars"
    go = subprocess.run(["go", "version"], check=True, capture_output=True,
                        text=True, timeout=60).stdout.split()[2]
    return {
        **versions(spark),
        "go": go.removeprefix("go"),
        "postgresql": conn.execute("SHOW server_version").fetchone()[0].split()[0],
        "kafka_broker": _client_version(Path(os.environ["KAFKA_HOME"]) / "libs"),
        "kafka_clients": _client_version(jars),
        "packages": {name: _package_version(name) for name in packages},
        "jars": {path.name: file_sha256(path) for path in sorted(jars.glob("*.jar"))
                 if path.name in ("sql-kafka.jar", "token-provider.jar", "pool.jar")}}


def installed_packages():
    """Every installed distribution, also those that nobody pinned."""
    return sorted({f"{item.metadata['Name']}=={item.version}"
                   for item in metadata.distributions()})


def _client_version(folder):
    found = [path.stem.removeprefix("kafka-clients-")
             for path in Path(folder).glob("kafka-clients-*.jar")]
    return found[0] if len(found) == 1 else f"{len(found)} versions"


def _package_version(name):
    try:
        return metadata.version(name)
    except metadata.PackageNotFoundError:
        return "missing"


def version_differences(lock, packages, actual):
    found = [(name, want, actual.get(name), actual.get(name) == want)
             for name, want in lock["exact"].items()]
    for name, want in lock["series"].items():  # the patch version is not pinned
        value = str(actual.get(name))
        found.append((name, want + ".x", value,
                      value == want or value.startswith(want + ".")))
    for kind, wanted in (("packages", packages), ("jars", {
            name: jar["sha256"] for name, jar in lock["jars"].items()})):
        values = actual.get(kind, {})
        found += [(f"{kind}.{name}", want, values.get(name), values.get(name) == want)
                  for name, want in wanted.items()]
    return [f"{name}: expected {want}, actual {value}"
            for name, want, value, equal in found if not equal]


def source_differences(lock, packages, texts):
    text = "\n".join(texts)
    pins = {name + "==" + version
            for name, version in re.findall(_PIN, text)}
    found = [image for image in lock["images"].values() if image not in text]
    found += [f"{name}=={version}" for name, version in packages.items()
              if f"{name}=={version}" not in pins]
    found += [name for name, jar in lock["jars"].items()
              if "sha256:" + jar["sha256"] not in text]
    # A pin that was added to the build files has to reach the lock too.
    found += sorted(pins - {f"{n}=={v}" for n, v in packages.items()})
    return ["build files and lock differ: " + item for item in dict.fromkeys(found)]


def main(root=ROOT):
    try:
        lock, packages = read_locks(Path(root) / "locks")
        found = source_differences(lock, packages, [
            (Path(root) / name).read_text("utf-8") for name in BUILD_FILES])
    except (OSError, ReleaseError) as error:
        found = [f"not readable: {type(error).__name__}"]
    for line in found:
        print(line, file=sys.stderr)
    if not found:
        print("the lock agrees with the build files")
    return 2 if found else 0


if __name__ == "__main__":
    sys.exit(main())
