"""Run the code examples of the documentation and the README.

Each page's ``.. code-block:: python`` blocks run in order, in one namespace, the way a reader
runs them one after another. Paths under ``/tmp/`` in the examples, such as the storage URI
``file:///tmp/deker``, are redirected to a temporary directory, so the examples never touch the
real ``/tmp``.

A new page with examples is tested automatically. If its examples cannot run here, add it to
``SKIPPED_PAGES`` with the reason; if they continue the examples of another page, add it to
``PRELUDES``.
"""

import ast
import contextlib
import importlib.util
import io
import logging
import os
import re
import subprocess
import sys
import textwrap

from pathlib import Path
from typing import Dict, Iterator, List, Tuple

import pytest

from deker.client import Client
from deker.log import set_logging_level

ROOT = Path(__file__).resolve().parents[3]
DOCS = ROOT / "docs"

# Pages whose examples cannot run in the test suite, with the reason.
SKIPPED_PAGES: Dict[str, str] = {
    "deker/connecting_to_server.rst": "needs a DEKER server",
    "deker/parallel_writing.rst": "starts processes; see test_parallel_writing_tutorial",
}

# Pages whose examples continue another page's. The other page's blocks run first, up to the
# block that contains the given text, in a storage of their own.
PRELUDES: Dict[str, Tuple[str, str]] = {
    "index.rst": ("deker/quickstart.rst", "collection.delete()"),
    "deker/concepts.rst": ("deker/quickstart.rst", "collection.delete()"),
}

# Calls that need a package the examples do not import. If none of the packages is installed,
# the line with the call is left out, or the test fails in CI.
OPTIONAL_CALLS: Dict[str, Tuple[str, ...]] = {
    ".to_netcdf(": ("netCDF4", "scipy"),
}

# The longest a script of the parallel writing tutorial may run. It takes a few seconds.
SCRIPT_TIMEOUT = 120

Block = Tuple[int, str]


def skip_or_fail(reason: str) -> None:
    """Skip the test, or fail it in CI, where every package of the examples is installed."""
    if os.environ.get("CI"):
        pytest.fail(f"{reason}; in CI every package of the examples must be installed")
    pytest.skip(reason)


def rst_blocks(text: str) -> Iterator[Block]:
    """Yield the line number and code of every python block of an RST page."""
    lines = text.split("\n")
    i = 0
    while i < len(lines):
        if re.match(r"^\s*\.\. code-block:: python\s*$", lines[i]):
            indent = len(lines[i]) - len(lines[i].lstrip())
            i += 1
            while i < len(lines) and lines[i].strip().startswith(":"):
                i += 1
            start, body = i + 1, []
            while i < len(lines) and (
                not lines[i].strip() or len(lines[i]) - len(lines[i].lstrip()) > indent
            ):
                body.append(lines[i])
                i += 1
            yield start, textwrap.dedent("\n".join(body))
        else:
            i += 1


def markdown_blocks(text: str) -> Iterator[Block]:
    """Yield the line number and code of every python block of a Markdown page."""
    for match in re.finditer(r"^```python\n(.*?)^```", text, re.M | re.S):
        yield text[: match.start()].count("\n") + 2, match.group(1)


def page_blocks(page: str) -> List[Block]:
    """Return the python blocks of a page, given relative to the docs or as README.md."""
    path = ROOT / page if page == "README.md" else DOCS / page
    text = path.read_text()
    return list(markdown_blocks(text) if path.suffix == ".md" else rst_blocks(text))


def pages_with_examples() -> List[str]:
    """Return all pages with python blocks."""
    pages = ["README.md"]
    for path in sorted(DOCS.rglob("*.rst")):
        if "_build" in path.parts or "api" in path.relative_to(DOCS).parts:
            continue
        page = path.relative_to(DOCS).as_posix()
        if page_blocks(page):
            pages.append(page)
    return pages


def localize(code: str, root: Path) -> str:
    """Redirect paths under /tmp/ to root, and drop calls whose packages are missing."""
    code = code.replace("/tmp/", f"{root}/")
    for call, packages in OPTIONAL_CALLS.items():
        if any(importlib.util.find_spec(p) for p in packages):
            continue
        if call in code and os.environ.get("CI"):
            pytest.fail(f"{call} needs one of {packages}; in CI they must be installed")
        lines = code.split("\n")
        for n, line in enumerate(lines):
            if call in line:
                indent = line[: len(line) - len(line.lstrip())]
                lines[n] = f"{indent}pass  # skipped: needs one of {packages}"
        code = "\n".join(lines)
    return code


def skip_if_missing_imports(blocks: List[Block]) -> None:
    """Skip the test, or fail it in CI, if the examples import a package that is not installed."""
    for _, code in blocks:
        for node in ast.walk(ast.parse(code)):
            if isinstance(node, ast.Import):
                names = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom) and node.module:
                names = [node.module]
            else:
                continue
            for name in names:
                package = name.split(".")[0]
                if importlib.util.find_spec(package) is None:
                    skip_or_fail(f"could not import {package!r}")


def run_blocks(page: str, blocks: List[Block], namespace: dict, root: Path) -> None:
    """Run blocks in order in the namespace; fail with the page and line of a failing block."""
    root.mkdir(parents=True, exist_ok=True)
    for line, code in blocks:
        # A name in angle brackets is not a file: coverage leaves it out of its report, which
        # would otherwise fail with "No source for code".
        compiled = compile(localize(code, root), f"<{page}:{line}>", "exec")
        try:
            with contextlib.redirect_stdout(io.StringIO()):
                exec(compiled, namespace)  # noqa: S102
        except Exception as e:
            pytest.fail(f"The example at {page}, line {line}, raised {e!r}")


@pytest.fixture()
def restore_log_level() -> Iterator[None]:
    """Restore the DEKER log level, which the examples may change for the whole process."""
    level = logging.getLogger("Deker").level
    yield
    set_logging_level(logging.getLevelName(level) if level else "ERROR")


@pytest.mark.parametrize("page", pages_with_examples())
def test_doc_examples(
    page: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, restore_log_level: None
) -> None:
    """Run the examples of a page in order."""
    if page in SKIPPED_PAGES:
        pytest.skip(SKIPPED_PAGES[page])

    blocks = page_blocks(page)
    namespace: dict = {"__name__": "__main__"}
    monkeypatch.chdir(tmp_path)

    try:
        if page in PRELUDES:
            prelude_page, stop_at = PRELUDES[page]
            prelude = page_blocks(prelude_page)
            stop = next(n for n, (_, code) in enumerate(prelude) if stop_at in code)
            skip_if_missing_imports(prelude[:stop])
            run_blocks(prelude_page, prelude[:stop], namespace, tmp_path / "prelude")

        skip_if_missing_imports(blocks)
        run_blocks(page, blocks, namespace, tmp_path / "page")
    finally:
        for value in list(namespace.values()):
            if isinstance(value, Client) and value.is_open:
                value.close()


def write_script(code: str, tmp_path: Path) -> Path:
    """Write a script for the parallel writing tutorial, with its paths redirected."""
    tmp_path.mkdir(parents=True, exist_ok=True)
    script = tmp_path / "parallel_write.py"
    script.write_text(localize(code, tmp_path / "storage"))
    return script


def run_script(script: Path) -> str:
    """Run a script in a new interpreter that imports this DEKER, and return its output."""
    result = subprocess.run(  # noqa: S603
        [sys.executable, str(script)],
        cwd=script.parent,
        env={
            **os.environ,
            "PYTHONPATH": os.pathsep.join([str(ROOT), os.environ.get("PYTHONPATH", "")]),
        },
        capture_output=True,
        text=True,
        timeout=SCRIPT_TIMEOUT,
    )
    assert result.returncode == 0, result.stderr
    return result.stdout


def test_parallel_writing_tutorial(tmp_path: Path) -> None:
    """Run the parallel writing tutorial's complete script, and its steps joined as a script."""
    blocks = [code for _, code in page_blocks("deker/parallel_writing.rst")]
    whole_script, steps = blocks[-1], blocks[:-1]

    output = run_script(write_script(whole_script, tmp_path / "whole"))
    assert output.splitlines()[-2:] == ["0.0", "1350.27"]

    steps_script = "\n\n".join(steps) + '\n\nif __name__ == "__main__":\n    check()\n'
    output = run_script(write_script(steps_script, tmp_path / "steps"))
    assert output.splitlines()[0] == "(1800, 3600) (4, 4) (450, 900)"
    assert output.splitlines()[-2:] == ["0.0", "1350.27"]
