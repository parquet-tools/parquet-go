"""Check local Markdown links and run the README Quick Start from the repository root."""

import os
import re
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory


def prose(markdown):
    closing = None
    for line in markdown.splitlines():
        if closing:
            if closing.fullmatch(line):
                closing = None
        elif fence := re.match(r"^\s*(`{3,}|~{3,})", line):
            marker = fence[1]
            closing = re.compile(rf"\s*{marker[0]}{{{len(marker)},}}\s*")
        else:
            yield line


def headings(markdown):
    used = set()
    for line in prose(markdown):
        heading = re.match(r"^ {0,3}#{1,6}\s+(.+)", line)
        if not heading:
            continue
        base = re.sub(r"[^\w -]", "", heading[1].strip().lower()).replace(" ", "-")
        slug = base
        suffix = 0
        while slug in used:
            suffix += 1
            slug = f"{base}-{suffix}"
        used.add(slug)
    return used


def check_links(page):
    text = re.sub(r"`[^`\n]*`", "", "\n".join(prose(page.read_text())))
    links = re.findall(r"\]\(([^)]+)\)", text)
    definitions = re.findall(r"^ {0,3}\[([^\]\n]+)\]:[ \t]*<?([^\s>]+)", text, re.M)
    references = {name.casefold(): link for name, link in definitions}
    for label, name in re.findall(r"\[([^\[\]\n]+)\]\[([^\]\n]*)\]", text):
        key = (name or label).casefold()
        if key not in references:
            raise SystemExit(f"{page} has an undefined link reference [{key}]")
    links.extend(references.values())
    for link in links:
        if link.startswith(("https://", "http://", "mailto:")):
            continue
        path, _, anchor = link.partition("#")
        target = page.parent / path if path else page
        if not target.exists() or (anchor and anchor not in headings(target.read_text())):
            raise SystemExit(f"{page} has a broken link to {link}")


def section(readme, title):
    match = re.search(rf"^## {title}\n(.*?)(?=^## |\Z)", readme, re.M | re.S | re.I)
    if not match:
        raise SystemExit(f"README.md is missing the {title} heading")
    return match[1]


def installation_commands(install, module):
    blocks = re.findall(r"^[ \t]*```([^`\n]*)\n(.*?)^[ \t]*```[ \t]*$", install, re.M | re.S)
    project = get_args = None
    for language, block in blocks:
        if language.strip() not in ("", "sh", "bash"):
            continue
        for line in block.splitlines():
            words = re.sub(r"(?:^|\s)#.*", "", line).split()
            if len(words) == 4 and words[:3] == ["go", "mod", "init"]:
                project = words[-1]
            if words[:-1] in (["go", "get"], ["go", "get", "-v"]):
                if words[-1] in (module, module + "@latest"):
                    get_args = words[1:]
            if project and get_args:
                return project, get_args

    missing = "go mod init <module>" if not project else f"go get {module}"
    raise SystemExit(f"Expected '{missing}' in a sh, bash or untagged code block under Installation")


def quick_start():
    readme = Path("README.md").read_text()
    program = re.search(r"^```go\n(.*?)^```", section(readme, "Quick start"), re.M | re.S)
    if not program:
        raise SystemExit("Expected a Go code block under '## Quick start' in README.md")

    module = "github.com/parquet-tools/parquet-go"
    project, get_args = installation_commands(section(readme, "Installation"), module)

    with TemporaryDirectory() as work:
        def go(*args):
            try:
                return subprocess.check_output(
                    ["go", *args], cwd=work, env=dict(os.environ, GOWORK="off"),
                    text=True, stderr=subprocess.PIPE,
                )
            except subprocess.CalledProcessError as exc:
                detail = exc.stderr.strip() or f"exit code {exc.returncode}"
                raise SystemExit(f"go {' '.join(args)} failed: {detail}") from None
            except OSError as exc:
                raise SystemExit(f"Cannot run go {' '.join(args)}: {exc}") from None

        go("mod", "init", project)
        # Only the temporary module resolves the library to the checkout.
        go("mod", "edit", f"-replace={module}={Path.cwd()}")
        go(*get_args)
        (Path(work) / "main.go").write_text(program[1])
        output = go("run", "main.go")
        if output != "Ada 20\n":
            raise SystemExit(f"Unexpected Quick Start output {output!r}")


if __name__ == "__main__":
    pages = [Path("README.md"), Path("CONTRIBUTING.md"), Path("source/README.md")]
    for document in pages + sorted(Path("docs").glob("*.md")):
        check_links(document)
    quick_start()
