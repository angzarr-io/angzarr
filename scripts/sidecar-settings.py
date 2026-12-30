"""Hold the coordinator program to the core that it is built of (ruling 756): every
setting of `AppBuilder`, `Attach` and `Remote`, and every cargo feature of the
workspace's crates in it, is used in the program or stands in
crates/angzarr-coordinator-app/not-set.tsv with the reason why not. A setting that the
core gains and the program does not pass on is a promise that is not kept there, and
nothing else says so.

    python3 -I scripts/sidecar-settings.py <workspace root>

A setting is a public method that takes `mut self`. It is used where the program's code,
or `Elsewhere`'s, which makes its `Remote`s, calls a method of its name; a name that two
of the types have is to be called twice. A feature is used if either build of the program
has it on. Silent on a pass; else the first line is the summary, then a line for each
that is wrong; exit 1.
"""
import json
import re
import subprocess
import sys
from collections import Counter
from pathlib import Path

root = Path(sys.argv[1])
PROGRAM = "angzarr-coordinator-app"
LIST = root / "crates" / PROGRAM / "not-set.tsv"
TYPES = {
    "AppBuilder": "crates/angzarr-embedded-host/src/builder.rs",
    "Attach": "crates/angzarr-embedded-host/src/attach.rs",
    "Remote": "crates/angzarr-embedded/src/remote.rs",
}


def settings(of: str, source: str) -> dict[str, bool]:
    """The names of `of`'s settings in `source`, and whether each takes anything."""
    blocks = re.findall(rf"^impl(?:<[^\n]*>)? {of}(?:<\w+>)? {{\n(.*?)^}}", source, re.M | re.S)
    names = re.findall(r"^    pub fn (\w+)(?:<[^(]*>)?\(\s*mut self(,?)", "\n".join(blocks), re.M)
    if not names:
        sys.exit(f"sidecar settings: no setting of {of} is found, so nothing here can be believed")
    return {name: bool(comma) for name, comma in names}


def cargo(*args: str) -> str:
    run = ["cargo", *args, "--offline", "--manifest-path", str(root / "Cargo.toml")]
    return subprocess.run(run, check=True, stdout=subprocess.PIPE, text=True).stdout


def unset_settings() -> tuple[set[str], set[str]]:
    """Every setting, and those that the program does not use."""
    known = {of: settings(of, (root / path).read_text()) for of, path in TYPES.items()}
    had = Counter(name for names in known.values() for name in names)
    program = [p for p in (root / "crates" / PROGRAM / "src").rglob("*.rs") if ".test." not in p.name]
    program.append(root / "crates/angzarr-embedded-host/src/elsewhere.rs")
    code = "\n".join(re.sub(r"//.*", "", path.read_text()) for path in program)
    every, unset = set(), set()
    for of, name, takes in ((of, *setting) for of, names in known.items() for setting in names.items()):
        every.add(f"{of}.{name}")
        # `.metrics()` asks for them, and sets none.
        if len(re.findall(rf"\.{name}\({'(?!' if takes else '(?='}\))", code)) < had[name]:
            unset.add(f"{of}.{name}")
    return every, unset


def unset_features() -> tuple[set[str], set[str]]:
    """Every feature of the crates in the program, and those that it never has on."""
    metadata = json.loads(cargo("metadata", "--format-version", "1", "--no-deps"))
    offered = {p["name"]: set(p["features"]) - {"default"} for p in metadata["packages"]}
    tree = cargo("tree", "-q", "-p", PROGRAM, "-e", "normal", "--features", "delete", "--prefix", "none", "--format", "{p}|{f}")
    every, on = set(), set()
    for line in tree.splitlines():
        package, _, features = line.removesuffix(" (*)").partition("|")
        name = package.split(" ")[0]
        if name in offered and name != PROGRAM:
            every |= {f"{name}/{feature}" for feature in offered[name]}
            on |= {f"{name}/{feature}" for feature in features.split(",")}
    return every, every - on


def main() -> int:
    every, unset = (a | b for a, b in zip(unset_settings(), unset_features()))
    wrong, listed = [], set()
    for line in LIST.read_text().splitlines():
        if not line or line.startswith("#"):
            continue
        name, _, reason = line.partition("\t")
        if name in listed:
            wrong.append(f"{name} is listed twice")
        listed.add(name)
        if not reason.strip():
            wrong.append(f"{name} is listed without a reason")
    wrong += [f"{name} is not used in the program, and nothing says why" for name in sorted(unset - listed)]
    wrong += [f"{name} is listed, and used in the program" for name in sorted((listed & every) - unset)]
    wrong += [f"{name} is listed, and there is none" for name in sorted(listed - every)]
    if wrong:
        print(f"sidecar settings: {len(wrong)} wrong in {LIST.relative_to(root)}", *wrong, sep="\n")
    return 1 if wrong else 0


sys.exit(main())
