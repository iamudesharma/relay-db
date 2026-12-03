"""Expose repository guides alongside the docs tree without duplicating Markdown."""
from pathlib import Path
import re

from mkdocs.structure.files import File

ROOT = Path(__file__).resolve().parents[1]


def on_files(files, config):
    for name, source in [("quickstart.md", "README.md"), ("status.md", "IMPLEMENTATION_STATUS.md")]:
        content = (ROOT / source).read_text()
        content = content.replace("](docs/", "](").replace("](IMPLEMENTATION_STATUS.md", "](status.md")
        files.append(File.generated(config, name, content=content))
    groups = {}
    linked_assets = set()
    for file in sorted(files.documentation_pages(), key=lambda page: page.src_uri):
        path = Path(file.src_uri)
        for link in re.findall(r"\]\(([^#():\s]+)", file.content_string):
            linked_assets.add((ROOT / "docs" / path.parent / link).resolve())
        title = next((line[2:].strip() for line in file.content_string.splitlines()
                      if line.startswith("# ")), path.stem)
        groups.setdefault(path.parts[0] if len(path.parts) > 1 else "Guides", []).append(
            f"- [{title}]({file.src_uri})"
        )
    sections = ["# Reference library"]
    for group, entries in groups.items():
        sections.extend([f"## {group.capitalize()}", "\n".join(entries)])
    files.append(File.generated(config, "library.md", content="\n\n".join(sections)))
    for asset in list(files.media_files()):
        if asset.src_uri.startswith("benchmarks/") and Path(asset.abs_src_path).resolve() not in linked_assets:
            files.remove(asset)
    return files


def on_page_markdown(markdown, page, config, files):
    def resolve(match):
        path = (ROOT / "docs" / page.file.src_uri).parent / match[1]
        target = path.resolve()
        for name, location in [("README.md", "quickstart.md"), ("IMPLEMENTATION_STATUS.md", "status.md")]:
            if target == ROOT / name:
                return "](/" + location + (match[3] or "") + ")"
        if page.file.src_uri in {"quickstart.md", "status.md"} and not target.exists():
            target = (ROOT / match[1]).resolve()
        if target.is_relative_to(ROOT) and not target.is_relative_to(ROOT / "docs"):
            relative = target.relative_to(ROOT).as_posix()
            fragment = f"#L{match[2]}" if match[2] else match[3] or ""
            return f"](https://github.com/iamudesharma/relay-db/blob/main/{relative}{fragment})"
        return match[0]

    return re.sub(r"\]\(([^#():\s]+)(?::(\d+))?(#[^()\s]*)?\)", resolve, markdown)
