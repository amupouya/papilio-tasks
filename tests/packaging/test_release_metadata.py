import tomllib
from pathlib import Path

TEST_FILE = Path(__file__)
ROOT = TEST_FILE.resolve().parents[2]


def test_version_matches_public_documentation() -> None:
    with (ROOT / "pyproject.toml").open("rb") as stream:
        metadata = tomllib.load(stream)
    version: str = metadata["project"]["version"]

    for readme in ("README.md", "README.fa.md"):
        path = ROOT / readme
        content = path.read_text(encoding="utf-8")
        assert f"/badge/version-{version}-" in content

    changelog_path = ROOT / "CHANGELOG.md"
    changelog = changelog_path.read_text(encoding="utf-8")
    sections = f"\n{changelog}".split("\n## ")
    headings_and_notes = (section.partition("\n") for section in sections)
    matching_notes = [
        notes for heading, _, notes in headings_and_notes if heading == version
    ]
    assert len(matching_notes) == 1
    assert matching_notes[0].strip(), f"Release {version} needs notes in the changelog."
