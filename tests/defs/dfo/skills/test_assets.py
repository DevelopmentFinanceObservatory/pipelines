import re
import socket
import subprocess
from collections.abc import Iterable, Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import patch

import dagster as dg
import pytest
from upath import UPath

from dfo_pipelines.data_commons.export import ExportSpec
from dfo_pipelines.defs.dfo.ontology.assets import ONTOLOGY_MCF
from dfo_pipelines.defs.dfo.skills.assets import (
    MAX_FILE_BYTES,
    MAX_PATH_CHARACTERS,
    MAX_REFERENCES,
    _reference_dcid_suffix,
    dfo_skills_dc_export,
    dfo_skills_landing,
    dfo_skills_source,
    fetch_skills,
)
from dfo_pipelines.defs.export_specs import EXPORT_SPECS
from dfo_pipelines.extraction.metadata import METADATA_FILE_NAME
from dfo_pipelines.orchestration.landing import Observation
from dfo_pipelines.resources.file_store import UPathFileStoreResource
from dfo_pipelines.resources.skills_repository import (
    SkillsRepositoryResource,
)
from tests.helpers import (
    AutomationHarness,
    check_outcomes,
    exported_directory,
    landed_directory,
    materialization,
    materialize_landing,
    meta,
    project_definitions,
    record_observation,
)

FIXTURES = Path(__file__).parent / "fixtures"

REPOSITORY_URL = "https://github.com/example-org/example-skills"
# The repository the export fixtures' links were written for.
SKILLS_REPOSITORY = SkillsRepositoryResource(url=REPOSITORY_URL)


def git(repository: Path, *args: str) -> str:
    """Run git in a repository, with an identity so commits work anywhere"""
    return subprocess.run(
        ["git", "-c", "user.name=test", "-c", "user.email=test@example.com", *args],
        cwd=repository,
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()


def commit(
    repository: Path, files: dict[str, str], *, internal: dict[str, str] | None = None
) -> str:
    """Replace the repository's skills with the given files and commit it

    `files` go under `skills/` and `internal` under `internal/skills/`, which
    the repository lacks when none are given.
    """
    git(repository, "rm", "-rq", "--ignore-unmatch", "skills", "internal")
    roots = {"skills": files, "internal/skills": internal or {}}
    for root, root_files in roots.items():
        for name, text in root_files.items():
            path = repository / root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text)
    git(repository, "add", "-A")
    git(repository, "commit", "-qm", "update skills")
    return git(repository, "rev-parse", "HEAD")


INTERNAL_SKILLS = {
    "dfo-faq/SKILL.md": "---\nname: dfo-faq\ndescription: test\n---\n",
    "dfo-faq/attachments.yaml": "",
}

SKILLS = {
    "oda-concepts/SKILL.md": "---\nname: oda-concepts\ndescription: test\n---\n",
    "oda-concepts/references/core-oda.md": "What this covers: Core ODA.\n",
    "oda-concepts/attachments.yaml": "",
    "_template/SKILL.md": "---\nname: skill-template\ndescription: test\n---\n",
}


def redirect_repository(monkeypatch: pytest.MonkeyPatch, location: str) -> None:
    """Have git fetch REPOSITORY_URL from another location, through its own config"""
    monkeypatch.setenv("GIT_CONFIG_COUNT", "1")
    monkeypatch.setenv("GIT_CONFIG_KEY_0", f"url.{location}.insteadOf")
    monkeypatch.setenv("GIT_CONFIG_VALUE_0", REPOSITORY_URL)


@pytest.fixture
def upstream(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A local repository that git fetches in place of the skills repository"""
    repository = tmp_path / "dfo-skills"
    repository.mkdir()
    git(repository, "init", "-q", "--initial-branch=main")
    commit(repository, SKILLS)
    redirect_repository(monkeypatch, repository.as_uri())
    return repository


def head(repository: Path) -> str:
    """The commit at the head of a repository's checked-out branch"""
    return git(repository, "rev-parse", "HEAD")


def observation_of(commit: str) -> Observation:
    """The source's observation of a commit of the skills repository"""
    return Observation(
        data_version=commit,
        metadata={"dagster/uri": REPOSITORY_URL, "version": commit},
    )


def observed_instance(commit: str) -> dg.DagsterInstance:
    """An ephemeral instance on which the source has observed a commit"""
    instance = dg.DagsterInstance.ephemeral()
    observation = observation_of(commit)
    record_observation(
        instance,
        dfo_skills_source,
        data_version=observation.data_version,
        metadata=observation.metadata,
    )
    return instance


def materialize_skills(tmp_path: Path, commit: str) -> dg.ExecuteInProcessResult:
    """Run the landing asset on an observation of a commit, against a file store
    under tmp_path"""
    return materialize_landing(
        dfo_skills_landing, tmp_path, instance=observed_instance(commit)
    )


def files_under(directory: Path) -> dict[str, str]:
    """Every file below a directory but its extraction record, keyed on its path"""
    return {
        path.relative_to(directory).as_posix(): path.read_text()
        for path in directory.rglob("*")
        if path.is_file() and path.name != METADATA_FILE_NAME
    }


def landing_files(
    skills: dict[str, str], internal: dict[str, str] | None = None
) -> dict[str, str]:
    """The files a landing directory holds for a repository's two roots"""
    return {f"skills/{name}": text for name, text in skills.items()} | {
        f"internal/skills/{name}": text for name, text in (internal or {}).items()
    }


def test_landing_copies_the_skills_at_the_head_of_main(
    tmp_path: Path, upstream: Path
) -> None:
    """Test the published skills arrive unchanged, traced to their commit"""
    observed = head(upstream)

    result = materialize_skills(tmp_path, observed)

    assert files_under(landed_directory(result)) == landing_files(SKILLS)
    assert materialization(result).metadata["version"] == dg.TextMetadataValue(observed)
    assert check_outcomes(result) == {"skills_not_empty": True}


def test_landing_copies_the_observed_commit_not_one_pushed_after_it(
    tmp_path: Path, upstream: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test the landing lands and dates the version the source saw"""
    monkeypatch.setenv("GIT_COMMITTER_DATE", "2026-01-02T12:00:00+00:00")
    observed = commit(upstream, SKILLS, internal=INTERNAL_SKILLS)
    monkeypatch.setenv("GIT_COMMITTER_DATE", "2026-02-03T12:00:00+00:00")
    commit(upstream, SKILLS)

    result = materialize_skills(tmp_path, observed)

    assert files_under(landed_directory(result)) == landing_files(
        SKILLS, INTERNAL_SKILLS
    )
    metadata = materialization(result).metadata
    assert metadata["version"] == dg.TextMetadataValue(observed)
    assert metadata["source_release_date"] == dg.TextMetadataValue("2026-01-02")


@pytest.mark.parametrize(
    "internal", [None, INTERNAL_SKILLS], ids=["skills_root", "internal_root"]
)
def test_landing_release_date_is_the_last_commit_touching_a_skill_root(
    tmp_path: Path,
    upstream: Path,
    monkeypatch: pytest.MonkeyPatch,
    internal: dict[str, str] | None,
) -> None:
    """Test a later commit outside the skill roots leaves the release date unchanged"""
    monkeypatch.setenv("GIT_COMMITTER_DATE", "2026-01-02T12:00:00+00:00")
    skills = SKILLS | {"oda-channels/SKILL.md": "---\nname: x\n---\n"}
    commit(upstream, skills)
    if internal is not None:
        monkeypatch.setenv("GIT_COMMITTER_DATE", "2026-02-03T12:00:00+00:00")
        commit(upstream, skills, internal=internal)
    monkeypatch.setenv("GIT_COMMITTER_DATE", "2026-03-04T12:00:00+00:00")
    (upstream / "README.md").write_text("Skills for DFO agents.\n")
    git(upstream, "add", "README.md")
    git(upstream, "commit", "-qm", "add a readme")

    result = materialize_skills(tmp_path, head(upstream))

    expected = "2026-01-02" if internal is None else "2026-02-03"
    assert materialization(result).metadata[
        "source_release_date"
    ] == dg.TextMetadataValue(expected)


def test_landing_release_date_is_when_a_merge_reached_main(
    tmp_path: Path, upstream: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test a skill merged from a branch dates from the merge, not its own commit"""
    git(upstream, "checkout", "-qb", "feature")
    monkeypatch.setenv("GIT_COMMITTER_DATE", "2026-01-02T12:00:00+00:00")
    commit(upstream, SKILLS | {"oda-channels/SKILL.md": "---\nname: x\n---\n"})
    git(upstream, "checkout", "-q", "main")
    monkeypatch.setenv("GIT_COMMITTER_DATE", "2026-02-03T12:00:00+00:00")
    git(upstream, "merge", "-q", "--no-ff", "-m", "merge feature", "feature")

    result = materialize_skills(tmp_path, head(upstream))

    assert materialization(result).metadata[
        "source_release_date"
    ] == dg.TextMetadataValue("2026-02-03")


def test_landing_fails_on_a_repository_that_never_had_a_skills_root(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test a repository whose history has no `skills/` names what is missing"""
    repository = tmp_path / "other"
    repository.mkdir()
    git(repository, "init", "-q", "--initial-branch=main")
    (repository / "README.md").write_text("Not a skills repository.\n")
    git(repository, "add", "README.md")
    git(repository, "commit", "-qm", "add a readme")
    redirect_repository(monkeypatch, repository.as_uri())

    with pytest.raises(RuntimeError, match="has no skills/ directory"):
        materialize_skills(tmp_path, head(repository))


def test_fetch_writes_to_a_directory_that_does_not_exist_yet(
    tmp_path: Path, upstream: Path
) -> None:
    """Test the fetch creates its directory, as an object store does not until a
    file is written to it"""
    directory = tmp_path / "landing"

    fetch_skills(UPath(directory), observation_of(head(upstream)))

    assert files_under(directory) == landing_files(SKILLS)


@dg.asset(name="dfo_ontology_landing")
def _stub_ontology_landing() -> str:
    """A compiled ontology, standing in for the one the ontology pipeline writes"""
    return str(FIXTURES / "ontology")


def test_landing_check_fails_when_only_the_template_exists(
    tmp_path: Path, upstream: Path
) -> None:
    """Test the template is not counted as a skill, and blocks the export"""
    commit(upstream, {"_template/SKILL.md": SKILLS["_template/SKILL.md"]})

    result = dg.materialize(
        [dfo_skills_landing, dfo_skills_dc_export, _stub_ontology_landing],
        instance=observed_instance(head(upstream)),
        resources={
            "landing_file_store": UPathFileStoreResource(
                base_path=str(tmp_path / "landing")
            ),
            "export_file_store": UPathFileStoreResource(
                base_path=str(tmp_path / "processed")
            ),
            "skills_repository": SKILLS_REPOSITORY,
        },
        raise_on_error=False,
    )

    [check] = result.get_asset_check_evaluations()
    assert not check.passed
    assert not result.asset_materializations_for_node("dfo_skills_dc_export")


@pytest.mark.usefixtures("download_clock")
def test_landing_drops_a_skill_deleted_upstream(tmp_path: Path, upstream: Path) -> None:
    """Test a rerun lands only the skills upstream holds, not the earlier copy's"""
    commit(upstream, SKILLS, internal=INTERNAL_SKILLS)
    materialize_skills(tmp_path, head(upstream))
    replaced = {"oda-channels/SKILL.md": "---\nname: oda-channels\n---\n"}
    commit(upstream, replaced)

    result = materialize_skills(tmp_path, head(upstream))

    assert files_under(landed_directory(result)) == landing_files(replaced)


@pytest.mark.usefixtures("download_clock")
def test_landing_keeps_the_previous_copy_when_the_clone_fails(
    tmp_path: Path, upstream: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test a failed fetch leaves the earlier copy in place"""
    published = landed_directory(materialize_skills(tmp_path, head(upstream)))

    redirect_repository(monkeypatch, (tmp_path / "missing").as_uri())
    with pytest.raises(RuntimeError, match="git clone failed"):
        materialize_skills(tmp_path, head(upstream))

    assert files_under(published) == landing_files(SKILLS)
    assert list(published.parent.iterdir()) == [published]


def test_landing_fails_when_git_stalls(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test a remote that never responds fails the run rather than hanging it"""
    # Connections queue in the backlog but are never accepted or answered.
    with socket.create_server(("127.0.0.1", 0)) as server:
        host, port = server.getsockname()
        redirect_repository(monkeypatch, f"http://{host}:{port}/dfo-skills")
        with (
            patch("dfo_pipelines.defs.dfo.skills.assets.GIT_TIMEOUT_SECONDS", 1),
            pytest.raises(RuntimeError, match="git clone timed out after 1 seconds"),
        ):
            materialize_skills(tmp_path, "0" * 40)


@pytest.mark.parametrize(
    ("link", "target", "error"),
    [
        (
            "skills/oda-concepts/references/leak.md",
            "SKILL.md",
            "oda-concepts/references/leak.md",
        ),
        ("skills", ".", "skills/ as a symlink"),
        ("internal", ".", "internal/ as a symlink"),
        (
            "internal/skills/dfo-faq/references/leak.md",
            "SKILL.md",
            "under internal/skills/: ['dfo-faq/references/leak.md']",
        ),
    ],
    ids=[
        "file_under_skills",
        "skills_directory",
        "parent_of_the_internal_root",
        "file_under_internal_skills",
    ],
)
@pytest.mark.usefixtures("download_clock")
def test_landing_rejects_a_symlink_and_keeps_the_previous_copy(
    tmp_path: Path, upstream: Path, link: str, target: str, error: str
) -> None:
    """Test a committed symlink fails the fetch rather than copying its target"""
    published = landed_directory(materialize_skills(tmp_path, head(upstream)))
    secret = tmp_path / "secret"
    secret.mkdir()
    (secret / "SKILL.md").write_text("not for the graph")
    git(upstream, "rm", "-rq", "--ignore-unmatch", link)
    (upstream / link).parent.mkdir(parents=True, exist_ok=True)
    (upstream / link).symlink_to(secret / target)
    git(upstream, "add", "-A")
    git(upstream, "commit", "-qm", "add a symlink")

    with pytest.raises(RuntimeError, match=re.escape(error)):
        materialize_skills(tmp_path, head(upstream))

    assert files_under(published) == landing_files(SKILLS)
    assert list(published.parent.iterdir()) == [published]


class _SkillsAutomation(AutomationHarness):
    """Drives the skills assets against an ephemeral instance, as the daemon does

    The local repository stands in for the skills repository, so committing to
    it is what moves the observed version.
    """

    def __init__(self, tmp_path: Path) -> None:
        super().__init__(
            tmp_path,
            source=dfo_skills_source,
            raw_assets=[dfo_skills_landing],
            resources={"skills_repository": SKILLS_REPOSITORY},
        )

    def _start_mocks(self) -> None:
        """The upstream fixture redirects git, so there is nothing to patch"""


def test_source_is_requested_once_per_daily_cron_tick(
    tmp_path: Path, upstream: Path
) -> None:
    """Test the source's condition requests one observation per UTC day"""
    with _SkillsAutomation(tmp_path) as automation:
        # A baseline tick: every condition is reset on its initial evaluation,
        # so the first tick requests nothing whatever the time is.
        automation.source_tick(at=datetime(2026, 8, 25, 12, 0, tzinfo=UTC))

        assert automation.source_tick(at=datetime(2026, 8, 25, 13, 0, tzinfo=UTC)) == 0
        assert automation.source_tick(at=datetime(2026, 8, 26, 0, 1, tzinfo=UTC)) == 1
        assert automation.source_tick(at=datetime(2026, 8, 26, 0, 2, tzinfo=UTC)) == 0


def test_landing_is_not_rerun_when_main_is_unchanged(
    tmp_path: Path, upstream: Path
) -> None:
    """Test a repeat observation of the same commit requests no rerun"""
    with _SkillsAutomation(tmp_path) as automation:
        automation.observe()
        automation.materialize(dfo_skills_landing)
        # A baseline tick, not evidence: every condition is reset on its initial
        # evaluation, so the first tick requests nothing whatever the source did.
        automation.tick()

        automation.observe()

        assert automation.tick() == {"dfo_skills_landing": 0}


@pytest.mark.usefixtures("download_clock")
def test_landing_is_rerun_once_when_main_moves(tmp_path: Path, upstream: Path) -> None:
    """Test a new commit on main requests the landing directory, and only once"""
    with _SkillsAutomation(tmp_path) as automation:
        automation.observe()
        automation.materialize(dfo_skills_landing)
        automation.tick()  # baseline, as above

        commit(upstream, SKILLS | {"oda-channels/SKILL.md": "---\nname: x\n---\n"})
        automation.observe()

        assert automation.tick() == {"dfo_skills_landing": 1}

        automation.materialize(dfo_skills_landing)

        assert automation.tick() == {"dfo_skills_landing": 0}


def test_source_observes_the_head_commit_of_the_repository(upstream: Path) -> None:
    """Test the source reports the head commit as its version and the repository as its uri"""
    observe = dfo_skills_source.observe_fn
    assert observe is not None

    result = observe(skills_repository=SKILLS_REPOSITORY)

    head = git(upstream, "rev-parse", "HEAD")
    assert isinstance(result, dg.ObserveResult)
    assert result.data_version == dg.DataVersion(head)
    assert result.metadata == {
        "dagster/uri": dg.TextMetadataValue(REPOSITORY_URL),
        "version": dg.TextMetadataValue(head),
    }


def test_dc_export_writes_the_expected_bundle(tmp_path: Path) -> None:
    """Test a skill, its reference and its attachments export as the expected bundle

    The skill's attachments.yaml lists two ontology nodes and two export
    provenances, exported in file order, and is itself left out of the bundle.
    """
    result = dfo_skills_dc_export(
        context=dg.build_asset_context(),
        export_file_store=UPathFileStoreResource(base_path=str(tmp_path)),
        skills_repository=SKILLS_REPOSITORY,
        dfo_skills_landing=str(FIXTURES),
        dfo_ontology_landing=str(FIXTURES / "ontology"),
    )

    out_dir = exported_directory(result)
    assert files_under(out_dir) == files_under(FIXTURES / "dc_export")


def write_skill(
    skills_root: Path,
    name: str,
    references: dict[str, str] | None = None,
    *,
    files: dict[str, str] | None = None,
) -> None:
    """Write a minimal raw skill directory

    `references` are the files under references/, and `files` any other files,
    keyed on their path relative to the skill directory. The attachments.yaml
    is empty, attaching the skill nowhere, unless `files` holds one.
    """
    skill_dir = skills_root / name
    skill_dir.mkdir(parents=True)
    (skill_dir / "SKILL.md").write_text(f"---\nname: {name}\ndescription: test\n---\n")
    written = {f"references/{path}": text for path, text in (references or {}).items()}
    for relative, text in ({"attachments.yaml": ""} | written | (files or {})).items():
        path = skill_dir / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)


def write_ontology(ontology_root: Path, dcids: Iterable[str] = ()) -> Path:
    """Write a minimal compiled ontology MCF holding the given node dcids"""
    ontology_root.mkdir(parents=True, exist_ok=True)
    (ontology_root / ONTOLOGY_MCF).write_text(
        "".join(f"Node: {dcid}\n" for dcid in dcids)
    )
    return ontology_root


def export_skills(
    tmp_path: Path,
    ontology_root: Path | None = None,
    *,
    landing_directory: Path | None = None,
    skills_repository: SkillsRepositoryResource = SKILLS_REPOSITORY,
) -> tuple[dg.MaterializeResult, Path]:
    """Run the export asset against a raw skills and ontology directory

    The landing directory defaults to tmp_path, whose `skills/` and
    `internal/skills/` are then the roots, and the ontology to an empty one.
    """
    if ontology_root is None:
        ontology_root = write_ontology(tmp_path / "ontology")
    result = dfo_skills_dc_export(
        context=dg.build_asset_context(),
        export_file_store=UPathFileStoreResource(base_path=str(tmp_path / "processed")),
        skills_repository=skills_repository,
        dfo_skills_landing=str(landing_directory or tmp_path),
        dfo_ontology_landing=str(ontology_root),
    )
    assert isinstance(result, dg.MaterializeResult)
    return result, exported_directory(result)


def test_landing_and_export_carry_a_skill_from_each_root(
    tmp_path: Path, upstream: Path
) -> None:
    """Test both roots reach the landing directory and each skill links to its own"""
    commit(upstream, SKILLS, internal=INTERNAL_SKILLS)

    raw_result = materialize_skills(tmp_path, head(upstream))

    landing_directory = landed_directory(raw_result)
    assert files_under(landing_directory) == landing_files(SKILLS, INTERNAL_SKILLS)
    assert materialization(raw_result).metadata["skill_count"] == dg.IntMetadataValue(2)

    export_result, out_dir = export_skills(
        tmp_path, landing_directory=landing_directory
    )

    assert meta(export_result, "skill_count", dg.IntMetadataValue).value == 2
    nodes = (out_dir / "custom_nodes.mcf").read_text()
    assert f'url: "{REPOSITORY_URL}/tree/main/skills/oda-concepts"\n' in nodes
    assert f'url: "{REPOSITORY_URL}/tree/main/internal/skills/dfo-faq"\n' in nodes


def test_dc_export_rejects_a_name_in_both_roots(tmp_path: Path) -> None:
    """Test two skills that would share a graph id fail before anything is written"""
    write_skill(tmp_path / "skills", "example-skill")
    write_skill(tmp_path / "internal/skills", "example-skill")
    write_skill(tmp_path / "internal/skills", "other-skill")

    with pytest.raises(RuntimeError, match=r"\['example-skill'\] are in more than one"):
        export_skills(tmp_path)

    assert not (tmp_path / "processed").exists()


def test_dc_export_fails_when_the_internal_root_cannot_be_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test a store error on the internal root is not read as having no such root

    The root is patched to behave as a remote store's does when a request for
    it fails: listing it raises, and asking whether it is a directory answers
    False.
    """
    write_skill(tmp_path / "skills", "example-skill")
    write_skill(tmp_path / "internal/skills", "other-skill")
    internal_root = UPath(tmp_path) / "internal/skills"
    path_class = type(internal_root)
    is_dir, iterdir = path_class.is_dir, path_class.iterdir

    def failing_is_dir(self: UPath, **kwargs: Any) -> bool:
        return self != internal_root and is_dir(self, **kwargs)

    def failing_iterdir(self: UPath) -> Iterator[UPath]:
        if self == internal_root:
            raise PermissionError(f"cannot list {self}")
        return iterdir(self)

    monkeypatch.setattr(path_class, "is_dir", failing_is_dir)
    monkeypatch.setattr(path_class, "iterdir", failing_iterdir)

    with pytest.raises(PermissionError, match="cannot list"):
        export_skills(tmp_path)

    assert not (tmp_path / "processed").exists()


@pytest.mark.parametrize(
    "unreadable",
    ["internal/skills/other-skill", "skills/example-skill/references/note.md"],
    ids=["skill-directory", "reference-file"],
)
def test_dc_export_fails_when_a_listed_entry_cannot_be_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, unreadable: str
) -> None:
    """Test a store error on a listed entry does not drop it from the export

    The entry is patched to behave as a remote store's does when a request for
    its metadata fails: reading its metadata raises, and asking whether it is a
    directory or a file answers False.
    """
    write_skill(tmp_path / "skills", "example-skill", {"note.md": "A note.\n"})
    write_skill(tmp_path / "internal/skills", "other-skill")
    entry = UPath(tmp_path) / unreadable
    path_class = type(entry)
    is_dir, is_file, stat = path_class.is_dir, path_class.is_file, path_class.stat

    def failing_is_dir(self: UPath, **kwargs: Any) -> bool:
        return self != entry and is_dir(self, **kwargs)

    def failing_is_file(self: UPath, **kwargs: Any) -> bool:
        return self != entry and is_file(self, **kwargs)

    def failing_stat(self: UPath, **kwargs: Any) -> Any:
        if self == entry:
            raise PermissionError(f"cannot read {self}")
        return stat(self, **kwargs)

    monkeypatch.setattr(path_class, "is_dir", failing_is_dir)
    monkeypatch.setattr(path_class, "is_file", failing_is_file)
    monkeypatch.setattr(path_class, "stat", failing_stat)

    with pytest.raises(PermissionError):
        export_skills(tmp_path)

    assert not (tmp_path / "processed").exists()


def test_dc_export_rejects_a_landing_without_a_skills_root(
    tmp_path: Path,
) -> None:
    """Test a landing directory holding skills at its top level is not read as empty"""
    write_skill(tmp_path, "example-skill")

    with pytest.raises(RuntimeError, match="has no skills/ directory"):
        export_skills(tmp_path)

    assert not (tmp_path / "processed").exists()


def test_landing_and_export_skip_a_draft_with_only_a_readme(
    tmp_path: Path, upstream: Path
) -> None:
    """Test a `_draft/README.md`-only directory is skipped by both, without raising"""
    commit(upstream, SKILLS | {"_draft/README.md": "Notes for a draft skill.\n"})

    raw_result = materialize_skills(tmp_path, head(upstream))
    assert materialization(raw_result).metadata["skill_count"] == dg.IntMetadataValue(1)

    export_result, _ = export_skills(
        tmp_path, landing_directory=landed_directory(raw_result)
    )
    assert meta(export_result, "skill_count", dg.IntMetadataValue).value == 1


def test_landing_and_export_skip_a_draft_with_a_skill_file(
    tmp_path: Path, upstream: Path
) -> None:
    """Test a `_draft/SKILL.md` with valid front matter is still skipped by both"""
    commit(
        upstream,
        SKILLS | {"_draft/SKILL.md": "---\nname: draft-skill\n---\n"},
    )

    raw_result = materialize_skills(tmp_path, head(upstream))
    assert materialization(raw_result).metadata["skill_count"] == dg.IntMetadataValue(1)

    export_result, _ = export_skills(
        tmp_path, landing_directory=landed_directory(raw_result)
    )
    assert meta(export_result, "skill_count", dg.IntMetadataValue).value == 1


def test_dc_export_exports_a_nested_reference(tmp_path: Path) -> None:
    """Test a reference nested under references/ is exported with a path-based DCID"""
    skills_root = tmp_path / "skills"
    write_skill(skills_root, "example-skill", {"sub/a.md": "nested content\n"})

    result, out_dir = export_skills(tmp_path)

    nodes = (out_dir / "custom_nodes.mcf").read_text()
    assert 'Node: dcid:skill/example-skill/sub/a\nname: "references/sub/a.md"' in nodes
    assert "agentSkillReferences: dcid:skill/example-skill/sub/a" in nodes
    assert meta(result, "reference_count", dg.IntMetadataValue).value == 1


def test_reference_dcid_suffix_reads_a_gcs_path() -> None:
    """Test a reference in a gs:// landing store gets the same suffix as a local one"""
    skill_path = UPath("gs://bucket/landing/skills/example-skill")
    reference_path = skill_path / "references" / "a.md"

    assert _reference_dcid_suffix(skill_path, reference_path) == "a"


def test_dc_export_disambiguates_references_sharing_a_stem(tmp_path: Path) -> None:
    """Test references/a/x.md and references/b/x.md produce two distinct nodes"""
    skills_root = tmp_path / "skills"
    write_skill(
        skills_root, "example-skill", {"a/x.md": "from a\n", "b/x.md": "from b\n"}
    )

    result, out_dir = export_skills(tmp_path)

    nodes = (out_dir / "custom_nodes.mcf").read_text()
    assert "Node: dcid:skill/example-skill/a/x" in nodes
    assert "Node: dcid:skill/example-skill/b/x" in nodes
    assert meta(result, "reference_count", dg.IntMetadataValue).value == 2


def assert_export_fails(
    tmp_path: Path,
    skill_name: str,
    file: str,
    problem: str = "",
    ontology_root: Path | None = None,
) -> None:
    """Assert the export raises an error naming the skill, file and problem

    The export must write nothing.
    """
    with pytest.raises(RuntimeError) as error:
        export_skills(tmp_path, ontology_root)

    assert f"skill {skill_name}: {file}: {problem}" in str(error.value)
    assert not (tmp_path / "processed").exists()


def test_dc_export_links_to_the_configured_repository_and_branch(
    tmp_path: Path,
) -> None:
    """Test the provenance and each skill link to the repository the resource names"""
    skills_root = tmp_path / "skills"
    write_skill(skills_root, "example-skill")
    url = "https://github.com/another-org/skills"

    _, out_dir = export_skills(
        tmp_path,
        skills_repository=SkillsRepositoryResource(url=url, branch="release"),
    )

    assert f'url: "{url}"\n' in (out_dir / "provenance.mcf").read_text()
    assert (
        f'url: "{url}/tree/release/skills/example-skill"\n'
        in (out_dir / "custom_nodes.mcf").read_text()
    )


@pytest.mark.parametrize(
    "url",
    [
        f"{REPOSITORY_URL}/",
        f"{REPOSITORY_URL}.git",
        "git@github.com:example-org/example-skills",
        "",
        f"{REPOSITORY_URL} ",
        "example-org/example-skills",
        "--upload-pack=example",
    ],
    ids=[
        "trailing_slash",
        "dot_git",
        "ssh",
        "empty",
        "trailing_space",
        "owner_and_repository_only",
        "git_option",
    ],
)
def test_assets_refuse_a_url_that_is_not_a_github_repository_page(
    tmp_path: Path, url: str
) -> None:
    """Test a URL that would publish broken skill links stops the export"""
    skills_root = tmp_path / "skills"
    write_skill(skills_root, "example-skill")

    with pytest.raises(dg.DagsterResourceFunctionError) as error:
        export_skills(tmp_path, skills_repository=SkillsRepositoryResource(url=url))

    assert isinstance(error.value.__cause__, ValueError)
    assert repr(url) in str(error.value.__cause__)
    assert not (tmp_path / "processed").exists()


def _project_skills_repository() -> object:
    """The skills repository resource as the project's definitions wire it"""
    project_resources = project_definitions().resources
    assert project_resources is not None
    return project_resources["skills_repository"]


def _observe_project_source() -> dg.ExecuteInProcessResult:
    """Observe the skills source with the resource the project's definitions wire"""
    project = dg.Definitions(
        assets=[dfo_skills_source],
        jobs=[dg.define_asset_job("observe", selection=[dfo_skills_source.key])],
        resources={"skills_repository": _project_skills_repository()},
    )
    return project.resolve_job_def("observe").execute_in_process()


def test_project_reads_the_repository_from_the_environment(
    upstream: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Test the deployment's variable decides which repository is observed"""
    monkeypatch.setenv("DFO_SKILLS_REPOSITORY_URL", REPOSITORY_URL)

    result = _observe_project_source()

    [observation] = result.asset_observations_for_node("dfo_skills_source")
    assert observation.metadata["version"].value == git(upstream, "rev-parse", "HEAD")


def test_project_fails_a_skills_run_at_launch_without_the_variable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Test an unset variable fails the run before any step, naming the variable"""
    monkeypatch.delenv("DFO_SKILLS_REPOSITORY_URL", raising=False)

    with pytest.raises(dg.DagsterInvalidConfigError, match="DFO_SKILLS_REPOSITORY_URL"):
        _observe_project_source()


@pytest.mark.parametrize(
    "path",
    [
        "references/diagram.png",
        "notes.md",
        "scripts/run.py",
        "references.md",
        "references/attachments.yaml",
    ],
    ids=[
        "non_markdown_reference",
        "root_markdown",
        "script",
        "references_file",
        "nested_attachments",
    ],
)
def test_dc_export_rejects_a_file_outside_the_bundle_layout(
    tmp_path: Path, path: str
) -> None:
    """Test a file other than SKILL.md, attachments.yaml and references/**/*.md fails"""
    skills_root = tmp_path / "skills"
    write_skill(skills_root, "example-skill", files={path: "stray"})

    assert_export_fails(tmp_path, "example-skill", path)


def test_dc_export_rejects_a_front_matter_name_that_differs_from_the_directory(
    tmp_path: Path,
) -> None:
    """Test a SKILL.md naming another skill than its directory fails the run"""
    skills_root = tmp_path / "skills"
    write_skill(skills_root, "example-skill")
    (skills_root / "example-skill" / "SKILL.md").write_text(
        "---\nname: other-skill\ndescription: test\n---\n"
    )

    assert_export_fails(tmp_path, "example-skill", "SKILL.md")


@pytest.mark.parametrize(
    ("skill_name", "skill_file"),
    [
        ("example-skill", "\n---\nname: example-skill\ndescription: test\n---\n"),
        ("example-skill", "----\nname: example-skill\ndescription: test\n----\n"),
        ("example-skill", "---\nname: example-skill\ndescription: [a, b]\n---\n"),
        ("example-skill", "---\nname: example-skill\n---\n"),
        ("example-skill", "---\nname: [example-skill]\ndescription: test\n---\n"),
        ("example-skill", "---\nname: example-skill\ndescription: &d test\n---\n"),
        (
            "example-skill",
            "---\nname: example-skill\ndescription: test\nalso: *d\n---\n",
        ),
        ("Foo_Bar", "---\nname: Foo_Bar\ndescription: test\n---\n"),
        ("a" * 65, f"---\nname: {'a' * 65}\ndescription: test\n---\n"),
    ],
    ids=[
        "leading_blank_line",
        "four_dash_fence",
        "list_description",
        "missing_description",
        "non_string_name",
        "yaml_anchor",
        "yaml_alias",
        "invalid_directory_id",
        "id_over_64_characters",
    ],
)
def test_dc_export_rejects_what_the_reader_would_drop(
    tmp_path: Path, skill_name: str, skill_file: str
) -> None:
    """Test a skill id or front matter the reader rejects fails the run"""
    skills_root = tmp_path / "skills"
    write_skill(skills_root, skill_name)
    (skills_root / skill_name / "SKILL.md").write_text(skill_file)

    assert_export_fails(tmp_path, skill_name, "SKILL.md")


def test_dc_export_rejects_a_reserved_skill_id(tmp_path: Path) -> None:
    """Test a skill whose id the Skills API reader reserves fails the run"""
    skills_root = tmp_path / "skills"
    write_skill(skills_root, "healthz")

    assert_export_fails(tmp_path, "healthz", "SKILL.md", "directory name is a skill id")


def test_dc_export_keeps_the_carriage_returns_of_a_crlf_skill_file(
    tmp_path: Path,
) -> None:
    """Test a CRLF SKILL.md parses and is exported byte for byte"""
    skills_root = tmp_path / "skills"
    write_skill(skills_root, "example-skill")
    (skills_root / "example-skill" / "SKILL.md").write_bytes(
        b"---\r\nname: example-skill\r\ndescription: test\r\n---\r\nBody\r\n"
    )

    _, out_dir = export_skills(tmp_path)

    nodes = (out_dir / "custom_nodes.mcf").read_text()
    assert "description: test\\r\\n---\\r\\nBody\\r\\n" in nodes


def test_dc_export_rejects_a_skill_file_over_the_size_limit(tmp_path: Path) -> None:
    """Test a SKILL.md over 256 KiB fails the run, and one at the limit passes"""
    skills_root = tmp_path / "skills"
    write_skill(skills_root, "example-skill")
    front_matter = "---\nname: example-skill\ndescription: test\n---\n"
    skill_file = skills_root / "example-skill" / "SKILL.md"
    skill_file.write_text(front_matter + "a" * (MAX_FILE_BYTES - len(front_matter)))

    export_skills(tmp_path / "at_limit", landing_directory=tmp_path)

    skill_file.write_text(front_matter + "a" * (MAX_FILE_BYTES - len(front_matter) + 1))

    assert_export_fails(tmp_path, "example-skill", "SKILL.md")


def test_dc_export_rejects_a_reference_over_the_size_limit(tmp_path: Path) -> None:
    """Test a reference over 256 KiB fails the run, naming the reference"""
    skills_root = tmp_path / "skills"
    write_skill(skills_root, "example-skill", {"big.md": "a" * (MAX_FILE_BYTES + 1)})

    assert_export_fails(tmp_path, "example-skill", "references/big.md")


def test_dc_export_measures_the_size_limit_in_encoded_bytes(tmp_path: Path) -> None:
    """Test a reference under the limit in characters but over it in bytes fails"""
    skills_root = tmp_path / "skills"
    write_skill(
        skills_root, "example-skill", {"wide.md": "\u00e9" * (MAX_FILE_BYTES // 2 + 1)}
    )

    assert_export_fails(tmp_path, "example-skill", "references/wide.md")


def test_dc_export_rejects_a_reference_that_is_not_utf8(tmp_path: Path) -> None:
    """Test a reference whose bytes are not UTF-8 fails the run, naming it"""
    skills_root = tmp_path / "skills"
    write_skill(skills_root, "example-skill", {"latin.md": ""})
    not_utf8 = b"caf\xe9\n"  # codespell:ignore caf
    (skills_root / "example-skill/references/latin.md").write_bytes(not_utf8)

    assert_export_fails(tmp_path, "example-skill", "references/latin.md")


def test_dc_export_rejects_more_than_the_reference_limit(tmp_path: Path) -> None:
    """Test 51 references fail the run, and 50 pass"""
    skills_root = tmp_path / "skills"
    write_skill(
        skills_root,
        "example-skill",
        {f"ref-{i}.md": "content\n" for i in range(MAX_REFERENCES)},
    )

    result, _ = export_skills(tmp_path / "at_limit", landing_directory=tmp_path)
    assert meta(result, "reference_count", dg.IntMetadataValue).value == MAX_REFERENCES

    (skills_root / "example-skill/references/extra.md").write_text("content\n")

    assert_export_fails(tmp_path, "example-skill", "references/")


def test_dc_export_rejects_a_path_over_the_length_limit(tmp_path: Path) -> None:
    """Test a bundle-relative path over 512 characters fails the run"""
    skills_root = tmp_path / "skills"
    # Segments stay short enough for the filesystem's name limit.
    segments = ["a" * 50] * 10
    path = "/".join(["references", *segments, "x.md"])
    assert len(path) > MAX_PATH_CHARACTERS
    write_skill(skills_root, "example-skill", files={path: "content\n"})

    assert_export_fails(tmp_path, "example-skill", path)


def test_dc_export_rejects_a_skill_directory_without_a_skill_file(
    tmp_path: Path,
) -> None:
    """Test a non-draft directory with no SKILL.md fails the run, naming it"""
    skills_root = tmp_path / "skills"
    (skills_root / "example-skill").mkdir(parents=True)

    assert_export_fails(tmp_path, "example-skill", "SKILL.md")


@pytest.mark.parametrize(
    "filename",
    ["Capitalized.md", "has space.md"],
    ids=["uppercase", "space"],
)
def test_dc_export_rejects_an_invalid_reference_filename(
    tmp_path: Path, filename: str
) -> None:
    """Test a reference filename outside the DCID charset raises a named error"""
    skills_root = tmp_path / "skills"
    write_skill(skills_root, "example-skill", {filename: "content\n"})

    with pytest.raises(RuntimeError, match=re.escape(filename)):
        export_skills(tmp_path)


@pytest.mark.parametrize(
    "attachments",
    ["", "# Attaches nowhere.\n", "applies_to: []\nsources: []\n"],
    ids=["empty_file", "comments_only", "empty_lists"],
)
def test_dc_export_writes_no_attachment_properties_for_empty_lists(
    tmp_path: Path, attachments: str
) -> None:
    """Test a skill that attaches nowhere exports with neither attachment property"""
    skills_root = tmp_path / "skills"
    write_skill(skills_root, "example-skill", files={"attachments.yaml": attachments})

    _, out_dir = export_skills(tmp_path)

    nodes = (out_dir / "custom_nodes.mcf").read_text()
    assert "skillAppliesTo: " not in nodes
    assert "skillAppliesToProvenance: " not in nodes


def test_dc_export_rejects_a_skill_without_an_attachments_file(
    tmp_path: Path,
) -> None:
    """Test a skill directory with no attachments.yaml fails the run"""
    skills_root = tmp_path / "skills"
    write_skill(skills_root, "example-skill")
    (skills_root / "example-skill" / "attachments.yaml").unlink()

    assert_export_fails(tmp_path, "example-skill", "attachments.yaml", "is missing")


@pytest.mark.parametrize(
    ("attachments", "problem"),
    [
        ("- dcid:ExampleNode\n", "is not a mapping"),
        ("applies_to: [\n", "file does not parse as YAML"),
        (
            "applies_to: []\nsource: []\n",
            "has keys other than applies_to and sources: ['source']",
        ),
        ("applies_to: dcid:ExampleNode\n", "'applies_to' is not a list"),
        ("sources:\n", "'sources' is not a list"),
        ("applies_to:\n  - 930\n", "'applies_to' entry 930 does not match"),
        (
            "applies_to:\n  - ExampleNode\n",
            "'applies_to' entry 'ExampleNode' does not match",
        ),
        (
            "applies_to:\n  - 'dcid:A, dcid:B'\n",
            "'applies_to' entry 'dcid:A, dcid:B' does not match",
        ),
        (
            "sources:\n  - dcid:OECDCreditorReportingSystem\n",
            "'sources' entry 'dcid:OECDCreditorReportingSystem' does not match",
        ),
        (
            "sources:\n  - dcid:provenance/a/b\n",
            "'sources' entry 'dcid:provenance/a/b' does not match",
        ),
        (
            "applies_to:\n  - dcid:ExampleNode\n  - dcid:ExampleNode\n",
            "'applies_to' lists ['dcid:ExampleNode'] more than once",
        ),
        ("applies_to: &a []\n", "file uses a YAML anchor or alias"),
        (
            "applies_to: &a [dcid:ExampleNode]\nsources: *a\n",
            "file uses a YAML anchor or alias",
        ),
        (
            "applies_to: []\napplies_to: [dcid:ExampleNode]\n",
            "file does not parse as YAML: a mapping repeats a key",
        ),
    ],
    ids=[
        "not_a_mapping",
        "invalid_yaml",
        "unknown_key",
        "string_value",
        "null_value",
        "non_string_entry",
        "entry_without_dcid_prefix",
        "entry_with_comma",
        "source_outside_provenance",
        "source_token_with_slash",
        "duplicate_entry",
        "yaml_anchor",
        "yaml_alias",
        "repeated_key",
    ],
)
def test_dc_export_rejects_a_malformed_attachments_file(
    tmp_path: Path, attachments: str, problem: str
) -> None:
    """Test an attachments.yaml outside the sidecar format fails the run"""
    skills_root = tmp_path / "skills"
    write_skill(skills_root, "example-skill", files={"attachments.yaml": attachments})

    assert_export_fails(tmp_path, "example-skill", "attachments.yaml", problem)


def test_dc_export_rejects_an_applies_to_target_missing_from_the_ontology(
    tmp_path: Path,
) -> None:
    """Test an unresolved ontology target fails the whole export, naming it"""
    skills_root = tmp_path / "skills"
    write_skill(
        skills_root,
        "example-skill",
        files={"attachments.yaml": "applies_to: [dcid:ExampleNode, dcid:Missing]\n"},
    )
    write_skill(
        skills_root,
        "other-skill",
        files={"attachments.yaml": "applies_to: [dcid:ExampleNode]\n"},
    )

    assert_export_fails(
        tmp_path,
        "example-skill",
        "attachments.yaml",
        "'applies_to' names nodes missing from the compiled ontology: ['dcid:Missing']",
        ontology_root=write_ontology(tmp_path / "ontology", ["dcid:ExampleNode"]),
    )


def test_dc_export_rejects_a_source_naming_no_exports_provenance(
    tmp_path: Path,
) -> None:
    """Test a provenance no export registers fails the export, naming it"""
    skills_root = tmp_path / "skills"
    write_skill(
        skills_root,
        "example-skill",
        files={"attachments.yaml": "sources: [dcid:provenance/NotAnExport]\n"},
    )

    assert_export_fails(
        tmp_path,
        "example-skill",
        "attachments.yaml",
        "'sources' names no export's provenance: ['dcid:provenance/NotAnExport']",
    )


@pytest.mark.parametrize(
    "spec", EXPORT_SPECS, ids=[spec.provenance_dcid for spec in EXPORT_SPECS]
)
def test_dc_export_attaches_a_skill_to_any_exports_provenance(
    tmp_path: Path, spec: ExportSpec
) -> None:
    """Test every registered export's provenance is a valid `sources` target"""
    skills_root = tmp_path / "skills"
    write_skill(
        skills_root,
        "example-skill",
        files={"attachments.yaml": f"sources: [{spec.minted_provenance_dcid}]\n"},
    )

    _, out_dir = export_skills(tmp_path)

    nodes = (out_dir / "custom_nodes.mcf").read_text()
    assert f"skillAppliesToProvenance: {spec.minted_provenance_dcid}\n" in nodes


def test_dc_export_attaches_a_skill_to_an_ontology_node_whose_dcid_has_a_slash(
    tmp_path: Path,
) -> None:
    """Test an `applies_to` target may carry a `/`, as place dcids do"""
    skills_root = tmp_path / "skills"
    write_skill(
        skills_root,
        "example-skill",
        files={"attachments.yaml": "applies_to: [dcid:country/PacificIslandsUS]\n"},
    )

    _, out_dir = export_skills(
        tmp_path,
        write_ontology(tmp_path / "ontology", ["dcid:country/PacificIslandsUS"]),
    )

    nodes = (out_dir / "custom_nodes.mcf").read_text()
    assert "skillAppliesTo: dcid:country/PacificIslandsUS\n" in nodes
