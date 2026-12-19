"""Run from the fork's trusted workflow revision, outside the source checkout."""
import concurrent.futures
import difflib
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys
import time

FORK = "ye-yi-yy/sirius"
UPSTREAM = "sirius-db/sirius"
PRS = (2328, 2425, 2428)
BRANCHES = [f"feat-ducklake-integration-phase{i}" for i in range(1, 4)]


def git(*args):
    return subprocess.check_output(["git", *args], text=True).strip()


def report(message):
    print(message, flush=True)
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as output:
        print(message, file=output)


def output(key, value):
    with open(os.environ["GITHUB_OUTPUT"], "a") as stream:
        print(f"{key}={value}", file=stream)


def prepare():
    git("init", "-q", "src")
    os.chdir("src")
    git("config", "user.name", "github-actions[bot]")
    git("config", "user.email", "41898282+github-actions[bot]@users.noreply.github.com")
    git("config", "merge.conflictStyle", "diff3")
    git("config", "advice.detachedHead", "false")
    git("remote", "add", "origin", f"https://github.com/{FORK}.git")
    git("fetch", "--no-tags", "origin", "main", *BRANCHES)
    git("fetch", "--no-tags", f"https://github.com/{UPSTREAM}.git", "main")
    return [git("rev-parse", "FETCH_HEAD")] + [
        git("rev-parse", "origin/" + name) for name in BRANCHES
    ]


def sync():
    git("init", "-q", "sync")
    os.chdir("sync")
    git("remote", "add", "origin", f"https://github.com/{FORK}.git")
    git("fetch", "--no-tags", "origin", "main")
    git("fetch", "--no-tags", f"https://github.com/{UPSTREAM}.git", "main")
    main = git("rev-parse", "FETCH_HEAD")
    if git("rev-parse", "origin/main") != os.environ["GITHUB_SHA"]:
        raise RuntimeError("Fork main moved. Retry from the new workflow revision.")
    if git("merge-base", "origin/main", main) != main:
        git("switch", "--detach", "origin/main")
        merge = subprocess.run(["git", "merge", "--no-commit", "--no-ff", main])
        if merge.returncode not in (0, 1) or git("rev-parse", "MERGE_HEAD") != main:
            raise RuntimeError("Cannot merge upstream main")
        # Keep the fork's own automation and exclude upstream workflow definitions.
        paths = git("ls-files", "--", ".github/workflows/").splitlines()
        workflows = {p for p in paths if Path(p).parent == Path(".github/workflows")
                     and p.endswith((".yaml", ".yml"))}
        keep = ".github/workflows/ducklake-daily.yml"
        workflows.discard(keep)
        if workflows:
            git("--literal-pathspecs", "rm", "--cached", "-f", "--", *sorted(workflows))
        git("restore", "--source=HEAD", "--staged", "--", ".github/ducklake_daily.py", keep)
        if git("ls-files", "-u"):
            raise RuntimeError("Review unresolved fork changes")
        tree = git("write-tree")
        merged = git("commit-tree", tree, "-p", "origin/main", "-p", main,
                     "-m", f"Sync upstream main at {main[:12]} [skip ci]")
        push([f"{merged}:refs/heads/main"])
    report(f"Fork main includes upstream `{main[:12]}`.")


def inspect():
    need = False
    active = True
    heads = []
    for number, branch in zip(PRS, BRANCHES):
        for _ in range(6):
            pr = json.loads(subprocess.check_output(
                ["gh", "api", f"repos/{UPSTREAM}/pulls/{number}"]))
            if pr["state"] != "open" or pr["mergeable"] is not None:
                break
            time.sleep(5)
        head = pr["head"]
        if pr["state"] != "open":
            active = False
            report(f"#{number} closed")
            continue
        if (head["repo"]["full_name"], head["ref"], pr["base"]["ref"]) != (FORK, branch, "main"):
            raise RuntimeError(f"#{number} changed source or target")
        if pr["mergeable"] is None:
            raise RuntimeError(f"#{number} mergeability unknown")
        status = "mergeable" if pr["mergeable"] else "conflict"
        need |= not pr["mergeable"]
        report(f"[#{number}]({pr['html_url']}) `{head['sha'][:12]}` — {status}")
        heads.append(head["sha"])
    if not active:
        if need:
            raise RuntimeError("Stack changed. Review remaining open PRs.")
        return
    refs = prepare()
    if refs[1:] != heads:
        raise RuntimeError("PR heads changed during inspection")
    for parent, child in zip(heads, heads[1:]):
        git("merge-base", "--is-ancestor", parent, child)
    for head in heads:
        result = subprocess.run(["git", "merge-tree", "--write-tree", "--name-only", refs[0], head], stdout=subprocess.DEVNULL)
        if result.returncode not in (0, 1):
            raise RuntimeError("Merge simulation failed")
        need |= result.returncode == 1
    report("Phase ancestry verified.")
    output("refs", " ".join(refs))
    output("repair", "yes" if need else "no")


def merge_registry(left, base, right):
    # Preserve a new upstream factory when both sides add a registry entry.
    declaration = r"std::array<connector, (\d+)> const entries\{make_seq_scan_connector\(\),\n"
    before = re.fullmatch(declaration, base)
    upstream = re.search(declaration + r"\Z", left)
    phase = re.fullmatch(declaration, right)
    if before and upstream and phase and int(phase[1]) == int(before[1]) + 1:
        size = int(upstream[1]) + 1
        return left[:upstream.start(1)] + str(size) + left[upstream.end(1):]

    # Append DuckLake after the other factories, preserving their order.
    last = "sirius::ducklake::scan_connector()"
    if base.endswith("};\n") and left.endswith("};\n") and last not in left:
        prefix = base.removesuffix("};\n") + ",\n"
        if left.startswith(prefix) and right.startswith(prefix):
            addition = right.removeprefix(prefix)
            if addition.strip() == last + "};":
                return left.removesuffix("};\n") + ",\n" + addition
    return None


def test_names(text):
    # Only join complete, independently named Catch2 cases.
    blocks = re.split(r"(?=^TEST_CASE\()", text.strip(), flags=re.M)
    names = set()
    for block in filter(None, blocks):
        case = re.fullmatch(r'TEST_CASE\("([^"]+)"[^{}]*\n\{\n.*?\n\}\s*', block, re.S)
        if not case or case[1] in names or block.count("{") != block.count("}"):
            return set()
        names.add(case[1])
    return names


# Keep the reviewed changes to a shared interface and its callers together.
# Fingerprint the original file transitions (paths, modes and full blob IDs),
# independent of commit dates, messages and unrelated files in the same PR.
BRIDGE = "src/ducklake/binding_bridge.cpp"
READER_TEST = "test/cpp/scan/test_parquet_delete_reader.cpp"
DELETE_API = (
    BRIDGE, READER_TEST, "src/ducklake/parquet_unit_ingestible.cpp",
    "src/op/scan/iceberg_metadata_reader.cpp", "src/op/scan/parquet_delete_reader.cpp",
    "src/op/scan/parquet_delete_reader.hpp", "test/cpp/io/s3/test_sirius_httpfs.cpp",
)


def transitions(commit, paths):
    raw = git("diff-tree", "--no-renames", "--no-abbrev", "--raw", "-r",
              commit + "^", commit, "--", *paths)
    return hashlib.sha256(raw.encode()).hexdigest()


# Original transitions -> reviewed rebased commit. No network lookup or
# dependence on force-pushed old tips. A missing reference disables reuse.
REVIEWED = (
    (DELETE_API, "e90e24bb91bb03236eb41031667561b55ec50cedb5e9c8debeabbad6542745e9", "7e1640111450b8c8284d8b37b668e50002c53503"),
    ((BRIDGE, READER_TEST), "3cb813bb6387b011010681f8c32b4509d62893e3e094358c9a36836a7145227d", "fbd72e3900429b566b1fccded16602c8216a72b8"),
    ((BRIDGE, READER_TEST), "a72696a19315bd65aa637b15b9a4f083d742699b7e478e274a85f7486f01d3ef", "5b232bbb9d750442c902d0b61fe0f96e845e5794"),
)


def reuse_reviewed(files):
    for paths, expected, reviewed in REVIEWED:
        if not files.intersection(paths) or transitions("REBASE_HEAD", paths) != expected:
            continue
        if subprocess.run(["git", "cat-file", "-e", reviewed + "^{commit}"],
                          stderr=subprocess.DEVNULL).returncode:
            continue
        # Reapply the reviewed delta to the new parent. A new overlap must
        # stop the job, even if the corresponding file originally merged cleanly.
        patch = subprocess.check_output(["git", "diff", "--binary", "--full-index",
                                         "--no-renames", reviewed + "^", reviewed, "--", *paths])
        git("restore", "--source=HEAD", "--staged", "--worktree", "--", *paths)
        subprocess.run(["git", "apply", "--3way", "--index", "-"], input=patch, check=True)
        report(f"Reapplied reviewed Parquet callback changes from `{reviewed[:12]}`.")
        return files.difference(paths)
    return files


OLD_RESOURCE = "rmm::device_async_resource_ref"
NEW_RESOURCE = "::cuda::mr::device_resource_ref"


def resource_migration(match, name):
    left, base, right = match.groups()
    return (name.startswith("src/") and name.endswith((".hpp", ".cpp", ".cu", ".cuh"))
            and OLD_RESOURCE in base and left == base.replace(OLD_RESOURCE, NEW_RESOURCE)
            and OLD_RESOURCE in right)


def extend_consumer(left, base, right):
    # Transfer a trailing row-group argument across a changed capture list,
    # leading offset parameter or surrounding factory setup. The entire
    # upstream edit must be just that parameter, with one unambiguous target.
    pattern = r"\]\((?:uint64_t(?: offset)?, )?(?:duckdb::)?DataChunk& chunk\) \{"
    original = re.findall(pattern, base)
    targets = re.findall(pattern, right)
    if len(original) != 1 or len(targets) != 1:
        return None
    for suffix in (", uint64_t", ", uint64_t row_group"):
        updated = original[0].replace(") {", suffix + ") {")
        if base.replace(original[0], updated) == left:
            return right.replace(targets[0], targets[0].replace(") {", suffix + ") {"))
    return None


def combine(match, name):
    left, base, right = match.groups()
    if name in DELETE_API:
        combined = extend_consumer(left, base, right)
        if combined is not None:
            return combined
    if resource_migration(match, name):
        return right.replace(OLD_RESOURCE, NEW_RESOURCE)
    if left == right or right == base:
        return left
    if left == base:
        return right
    if name == "src/planner/connector_registry.cpp":
        merged = merge_registry(left, base, right)
        if merged is not None:
            return merged
    if name == "test/cpp/scan/test_scan_contracts.cpp":
        label = r"Scan registry verifies all \w+ catalog functions"
        if re.sub(label, "Scan registry verifies core catalog functions", left) == right:
            return right
    if not base and name.startswith("test/cpp/"):
        first, second = test_names(left), test_names(right)
        if first and second and first.isdisjoint(second):
            return left.rstrip() + "\n\n" + right
    # Preserve independent test registrations and projection checks across refactors.
    if not base and left.startswith("if(CMAKE_GENERATOR ") and left.rstrip().endswith("endif()") and right.startswith("set_property(") and "SIRIUS_TEST_DUCKLAKE_PATH" in right:
        return left + right
    if right.startswith("    bool const same_mapped_projection =") and base.startswith("    if (!_slices.empty()"):
        offset = right.find("    if (!_slices.empty()")
        condition = right[offset:].replace(" && !same_mapped_projection", "")
        if offset > 0 and condition.split() == base.split() and left.count("!same_virtual_projection)") == 1:
            return right[:offset] + left.replace("!same_virtual_projection)", "!same_virtual_projection &&\n          !same_mapped_projection)")
    if not base.strip():
        lines = (left + right).splitlines(keepends=True)
        if all(line.startswith("#include ") for line in lines):
            return "".join(sorted(set(lines)))
        if all(re.fullmatch(r"\s*[\w./-]+\.(cpp|cu|cc|hpp)\s*", line) for line in lines):
            return "".join(dict.fromkeys(lines))
        raise ValueError("competing insertions")
    # Compose disjoint edits only. Keep punctuation, operators and literals intact.
    token = r'//[^\n]*|/\*[\s\S]*?\*/|"(?:\\.|[^"\\])*"|\w+|\s+|[^\w\s]+'
    original = re.findall(token, base)
    edits = set()
    for side in (left, right):
        updated = re.findall(token, side)
        matcher = difflib.SequenceMatcher(None, original, updated, autojunk=False)
        for tag, i, j, a, b in matcher.get_opcodes():
            if tag != "equal":
                edits.add((i, j, tuple(updated[a:b])))
    limit = len(original) + 1
    for start, end, replacement in sorted(edits, reverse=True):
        if end >= limit:
            raise ValueError("overlapping edits")
        original[start:end] = replacement
        limit = start
    return "".join(original)


def resolve():
    files = git("diff", "--name-only", "--diff-filter=U", "-z").rstrip("\0").split("\0")
    marker = re.compile(r"^<<<<<<< [^\n]*\n(.*?)^\|{7} [^\n]*\n(.*?)^=======\n(.*?)^>>>>>>> [^\n]*\n", re.M | re.S)
    for name in sorted(reuse_reviewed(set(files))):
        report(f"Resolving `{name}`")
        path = Path(name)
        if path.is_symlink() or path.suffix not in {".cpp", ".hpp", ".h", ".cu", ".cuh", ".cmake", ".txt", ".md"}:
            raise RuntimeError(f"Review conflict in {name}")
        try:
            source = path.read_text()
            result, count = marker.subn(lambda match: combine(match, name), source)
            # Also migrate signatures newly added outside the conflict.
            if (any(resource_migration(m, name) for m in marker.finditer(source))
                    and OLD_RESOURCE not in git("show", "HEAD:" + name)):
                result = result.replace(OLD_RESOURCE, NEW_RESOURCE)
        except ValueError as error:
            report(f"Manual resolution required in `{name}` — {error}")
            raise
        if not count or re.search(r"^(<<<<<<<|=======|>>>>>>>|\|{7})", result, re.M):
            raise RuntimeError(f"Unresolved conflict in {name}")
        path.write_text(result)
        git("add", "--", name)


def require_clean(tip):
    if git("rev-parse", "HEAD") != tip or git("status", "--porcelain", "--untracked-files=no"):
        raise RuntimeError(f"Tracked files or HEAD changed while checking {tip}")


def format_phase(base, tip):
    # Reproduce formatting in both jobs without running PR hooks in the writer.
    require_clean(tip)
    paths = subprocess.check_output(
        ["git", "diff", "--name-only", "--diff-filter=ACMRT", "-z", base, tip], text=True
    ).split("\0")
    files = [p for p in paths if p.endswith((".cpp", ".cc", ".cxx", ".cu", ".c", ".h",
                                            ".hpp", ".hxx", ".cuh", ".inl"))
             and not p.startswith(("experimental/", "src/include/third_party/"))]
    if not files:
        return tip
    if any(Path(p).is_symlink() or not Path(p).is_file() for p in files):
        raise RuntimeError("Cannot format a non-regular path")
    formatter = os.environ["DUCKLAKE_CLANG_FORMAT"]
    env = os.environ.copy()
    env.pop("GH_TOKEN", None)
    subprocess.run([formatter, "-fallback-style=none", "-style=file", "-i", "--", *files],
                   check=True, env=env)
    if not git("diff", "--name-only"):
        return tip
    git("--literal-pathspecs", "add", "--", *files)
    git("diff", "--cached", "--check")
    # Amend only the phase tip, preserving author and deterministic commit time.
    env = dict(os.environ, GIT_COMMITTER_DATE=git("show", "-s", "--format=%aI", tip))
    subprocess.run(["git", "-c", "core.hooksPath=/dev/null", "commit", "--amend",
                    "--no-edit", "--no-gpg-sign"], env=env, check=True)
    new = git("rev-parse", "HEAD")
    require_clean(new)
    report(f"Formatted {git('diff', '--shortstat', tip, new)} at `{new[:12]}`.")
    return new


def lint_phase(tip):
    require_clean(tip)
    if git("rev-parse", "HEAD:duckdb") != git("rev-parse", "HEAD:sirius-duckdb/duckdb"):
        raise RuntimeError("DuckDB source revisions differ")
    for test in ("duckdb_revision", "static_cudf_version", "rust_third_party"):
        subprocess.run(["pixi", "run", "--locked", "cmake", "-P", f"test/cmake/{test}/test.cmake"], check=True)
    subprocess.run(["pixi", "run", "--locked", "bash", "test/performance/test_sweep_threads.sh"], check=True)
    subprocess.run(["pixi", "run", "--locked", "pre-commit", "run",
                    "--show-diff-on-failure", "--all-files"], check=True)
    require_clean(tip)
    report(f"Lint passed at `{tip[:12]}`.")


def replay(refs):
    parent = refs[0]
    tips = []
    for i, head in enumerate(refs[1:]):
        old = refs[i] if i else git("merge-base", parent, head)
        if git("rev-list", "--merges", f"{old}..{head}"):
            raise RuntimeError("Review unexpected merge commits before replay")
        git("switch", "--detach", head)
        command = ["git", "rebase", "--no-update-refs", "--committer-date-is-author-date", "--onto", parent, old]
        while subprocess.run(command).returncode:
            if not git("diff", "--name-only", "--diff-filter=U"):
                raise RuntimeError("Rebase failed outside conflict resolution")
            resolve()
            command = ["git", "-c", "core.editor=true", "rebase", "--continue"]
        tip = git("rev-parse", "HEAD")
        git("merge-base", "--is-ancestor", parent, tip)
        if git("rev-list", "--count", f"{old}..{head}") != git("rev-list", "--count", f"{parent}..{tip}"):
            raise RuntimeError("Unexpected change to phase commit count")
        if tip == parent:
            raise RuntimeError("Refusing to amend the phase parent")
        tip = format_phase(parent, tip)
        git("diff", "--check", parent, tip)
        tips.append(tip)
        parent = tip
    return tips


def compile_phase(base, tip):
    git("switch", "--detach", tip)
    lint_phase(tip)
    git("submodule", "sync")
    git("submodule", "update", "--init", "--depth=1", "--jobs=5", "duckdb", "substrait",
        "cucascade", "sirius-duckdb/duckdb", "sirius-duckdb/extension-ci-tools")
    subprocess.run(["pixi", "run", "--locked", "cmake", "--preset", "release", "-B", "build/release",
                    "-DSIRIUS_DUCKDB_SOURCE_DIR=" + str(Path("duckdb").resolve()),
                    "-DCMAKE_EXPORT_COMPILE_COMMANDS=ON"], check=True)
    subprocess.run(["pixi", "run", "--locked", "ninja", "-C", "build/release",
                    "-j2", "cargo-build_sirius_engine", "sirius_nixl_build"], check=True)
    subprocess.run(["pixi", "run", "--locked", "python", str(Path(__file__).resolve()),
                    "objects", base], check=True)
    require_clean(tip)


def objects(base):
    files = {Path(f).resolve() for f in git("diff", "--name-only", "--diff-filter=ACMRT", base, "HEAD").splitlines()
             if f.endswith((".cpp", ".cu", ".cc", ".c"))}
    commands = json.loads(Path("build/release/compile_commands.json").read_text())
    entries = [e for e in commands if Path(e["file"]).resolve() in files]
    if not files or files != {Path(e["file"]).resolve() for e in entries}:
        raise RuntimeError("Missing compilation commands")
    def compile_one(entry):
        args = shlex.split(entry["command"])
        index = args.index("-o")
        args[index + 1] = "/dev/null"
        args.insert(index, "-O0")
        subprocess.run(args, cwd=entry["directory"], check=True)
    with concurrent.futures.ThreadPoolExecutor(2) as pool:
        list(pool.map(compile_one, entries))
    report(f"Compiled {len(entries)} targets at `{git('rev-parse', '--short', 'HEAD')}`.")


def push(args):
    env = os.environ.copy()
    env["GIT_CONFIG_COUNT"] = "1"
    env["GIT_CONFIG_KEY_0"] = "credential.helper"
    env["GIT_CONFIG_VALUE_0"] = "!gh auth git-credential"
    subprocess.run(["git", "push", "--atomic", "origin", *args], check=True, env=env)


def main(mode):
    if mode == "sync":
        sync()
    elif mode == "inspect":
        inspect()
    elif mode == "objects":
        objects(sys.argv[2])
    elif mode in ("lint", "build", "publish"):
        refs = prepare()
        if refs != os.environ["REFS"].split():
            raise RuntimeError("Upstream or phase heads moved")
        if mode == "lint":
            for tip in refs[1:]:
                git("switch", "--detach", tip)
                lint_phase(tip)
            return
        tips = replay(refs)
        if mode == "build":
            for base, tip in zip([refs[0]] + tips, tips):
                compile_phase(base, tip)
            output("tips", " ".join(tips))
        else:
            if tips != os.environ["TIPS"].split():
                raise RuntimeError("Replayed commits differ from compiled commits")
            args = []
            for name, old, new in zip(BRANCHES, refs[1:], tips):
                ref = f"refs/heads/{name}"
                args.extend([f"--force-with-lease={ref}:{old}", f"{new}:{ref}"])
            push(args)
            report("Published all three linted and compiled phases atomically.")


if __name__ == "__main__":
    main(sys.argv[1])
