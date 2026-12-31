"""Bring the parts of workspace files that Nerve wrote up to this release.

``nerve init`` writes the workspace templates once (:mod:`nerve.workspace`),
so a workspace keeps the text of the release that created it. At each start,
:func:`upgrade_workspace_files` replaces a part that is still what an earlier
release wrote with what this release writes. A part that somebody edited
stays as it is. The built-in cron jobs follow the same rule
(``bring_up_to_date`` in :mod:`nerve.cron.service`).

The parts:

* ``TOOLS.md``: the ``## Nerve platform`` section, from its heading to the
  next ``## `` heading. It is replaced when its text is one that a release
  shipped (:data:`SHIPPED_NERVE_PLATFORM`, in either memory wording).
* ``AGENTS.md``: the sentence that says the tools are listed in ``TOOLS.md``
  (:data:`SUPERSEDED_AGENTS_SENTENCES`). It is replaced only when
  ``TOOLS.md`` has no ``### Tools`` list.
* ``config/cron/prompts/skill-extractor-library.md`` and
  ``skill-reviser-library.md``: the library steps of the jobs
  ``skill-extractor`` and ``skill-reviser``, only for an agent with a hosted
  skills library. Each is written when it is missing, and replaced when its
  text is one that a release shipped (:data:`SHIPPED_LIBRARY_STEPS`).

Nothing is written under lockdown or in a workspace that is a git
repository: there the files change through the repository. ``nerve doctor``
reports a tool list that stays (:func:`tool_list_warning`).
"""

from __future__ import annotations

import hashlib
import logging
from pathlib import Path

logger = logging.getLogger(__name__)

NERVE_PLATFORM_HEADING = "## Nerve platform"
TOOL_LIST_HEADING = "### Tools"

# The SHA-256 of each "## Nerve platform" section that a release wrote into
# TOOLS.md, by mode: the template as shipped and its Loom wording, from the
# first template with the section (2026-10-10). Written by
# scripts/shipped_tools_md_sections.py. When a template's section changes, add
# the digests of the new text here (tests/test_workspace_upgrade.py fails
# until they are).
SHIPPED_NERVE_PLATFORM: dict[str, frozenset[str]] = {
    "personal": frozenset({
        "148f99fbd5d8b57ae8ba13aa551f679ba7dd2bbc48cbb70ee98e51393dd4cdc2",
        "1ba7980e6c2968cc06ae1abb268e1453972af9213c60904c52bdc12a2122328a",
        "1eed38ce4806e16df8031363fbcac208d4d5119f837ad8905a531e9928d240bf",
        "21fb6cb0c18b26f87acf747b70a6ad4072c59d1681947608acb16c1cf726299e",
        "260386340a1095b9fe07e6a7cd91623d8bceb79b4b0358828f3c3ce8c47c0001",
        "2c819d23baf5b60505f7b651a58a1912415202d67c56055831bd0e016b44d751",
        "318d749e51b0eab343ea315a257a7882091f0bd5201dff82aedb89ab6d845259",
        "399ee9a7b93f06bd3c3c912b38b9660f42767718c6551111bc9ec04ee71e7e52",
        "407ae7b0e2b9d874df38ab2b52f452b74ec53d241b998ecfff76a01cc5684b5b",
        "531c4ca923246581779997c6c57b448e4e1225c9505febd003906b1eef312e18",
        "59c13cf95031e63beb7c6e8d27fb1f60eeeb95401c1cf54b2957b5253647a550",
        "5f805407e2855ffb374cc5e42e4974e4fdcd1fcc49128e8622b30019688f0158",
        "613fb2b44a9d84a12c563706d3e9794f01f322bb314ee214dbce3b24669c7a95",
        "62426e1e779c6fca89b28a27bdc5ccf31a17122e32ac55b6a3e6c3f6949523f0",
        "63897b6b7f361cf8d49d5e80506b4632f19341eeb693d8f5cc77c56a60b1122f",
        "736ece1974a0cbea77c5ddfe811f4bb4d1c465de46e7b1bbd1fd50c61633b4be",
        "755e2cc2f2654ea1ae9ecd3285826d122b04e8e8651b5960eb8ae4951aa64545",
        "76e087f58c7b70f65b37849d241c64e8f1d8687d6c1e72fcaa6da6691696cd63",
        "802f724243a70702a022e25ba5c0427be05f07d9f232d36f05bc4cd937d9354d",
        "878fedff83e439bdeb40409d9e38caedef35f45807dc716c6199227877f6f738",
        "882774778d3e27f4315337a296635e1c573f29f8848b35914c2484b7aba04789",
        "8924bc860f88a7bf6791a88445cc287846f7c82eb8a3cb76c05e45dac5ba7455",
        "97b68c5011945c30f790caec01fc318916c05b7cf4064ef6e67c37887cb3eb49",
        "9ad2ace073279d2f4cfeed2f7b5b93235be67aa6cdac939c92c252d24aef0919",
        "9ad7b0f7826bc5a8bc47ef40c3d2478fd586341d6e229d5d85d600538b8ff319",
        "9ec53eb81d159e423254f2af5610ea22e5d8c7879cc1fc72c171e269657cc8cc",
        "a08aec6bcd85b41ca3198aacd198c83d9645c32e50f33a7dec41b33ed836532a",
        "a340cf006bd6bb99f522370165cb024e7cbd917ec73e3fcccc1845c61a817183",
        "a6a7ff71dddd370665a6697fc72dfd9ba692de20abb75298d6e5fc1f3c1bf0fe",
        "ab1eaf6b6176449f008680310556a0b13c9c33a7951fff985a55a8d075fb4fa7",
        "b1f2b9216e1274226f0c461705320d59999db08215200bb4f33c7490aa030294",
        "b81345cdf6b96462ab3a01bf0897c1bc6e6c02aad9a59656d5ebcdf9567b408b",
        "b9c5afb597cb1a2301752ebac552ae147169d993b1c6f7749a053a55d09689b3",
        "ba572cbbc4a72c376cbc6b4b7d3630de2a93add9dc9d7e34d308af85e1721089",
        "bb9329e3f24b51df8e3343d9df312817aed720016b5bb95fc322ce70d046f78f",
        "be39ab4a7e13e6bd037f5fcabaf219ae296109e60370409afc5493e1c14cddfc",
        "c199262220280d3dc158b1948caeedcd674b2bcf9171ceda50a5009dcddc10d0",
        "c70942786ac0ec33611883c5e85710de65c94c0d6bba791c4cd3c6ac5f320543",
        "c820f92fdf87ab4afbf7ff050c1f8429bdd1db3f5d5814a593a55a424754b56f",
        "d8120c43a57d9481fb30b99aec8cba662149f9e26921240f056526e18d52c318",
        "d81c048bb6f0eafda25c1613cb4c587cf380273a14d1ba0ec11413101fe55d91",
        "d918a2bee3210e2bb565c68fb38b0b8221a67152a1f869d5a054fa1c51a09671",
        "e147ee2f86af2ef545df8b8ecd68b21fb86e12267a6efac323afddc557063fc3",
        "e200afe49e149ac8860bf5e32514dc5b3c98b9cc1e702ad106f5590aa71d65ce",
        "e234f5785f59426e114237b16c18f54de31d2c30ae5c038a1aee2401ec24fea9",
        "f46c62fe8f8f28edfaeec67103572ffea71047cc05dda5953ffc79af8e71e806",
        "fbe1c4864bc8ca2785277a7b4221c2cef97915d47cc0a431df52c061903e6476",
        "fd0b3e2b6693b3096c6f41e608ebcc1a9419bee51a820f4a10e67566ddfd7a5e",
    }),
    "worker": frozenset({
        "03d5b725456b5f0432da14e6e455f1d813a619544dc8204f70e6ebec0faf3fbd",
        "068f49ee53ce6b00b63ca97a6d83039ab01c9e798bdb74e9c7bfdf2b540a8166",
        "124d6ec2c92f1733d8ba2261a26be309e7528224a50f69abf8f9cca54bc0ac33",
        "190044cca8e89f3af88c7745e9222595d6bb3570b6f8a54ad6b1296367aff4a2",
        "20933c9e5c19925862e687b38342b593de46da1d710b2a6c25ba9c9d65c36322",
        "240088f90401b15f37704f008018fc7a18394fd4c14d140df1d56580bf28b27e",
        "26f2afa30c71387e39a2b336138d8e769a7f92a76cbc74bb647a10f44d0be571",
        "32a869bea89d085fc4717e1c6c5251ecd7cd4d3100a9c6e6285da77d54313a57",
        "344918bc697c0db71c801910874026faa7bd7bac7791a30003cb60fd92fa7d8b",
        "34d354cd9b3f949e34634c78e91989834b88f6206d11c310ff710d467159c96c",
        "3cf468a4167e25fc28e3f5fb2f02da9f362e4b30b4e15247e61f5b794ff72654",
        "4d06cf7ec94d6b30b8b6826244e6c1537ffccb136e50db64fb62e6f11394e6f3",
        "5500d382c18b179867b4d5f580e638c0d8753474925435d74695a164d083bee3",
        "62fac919b697ab0db554564f4e1502e20148b16a51e782992ba5763c08e9531c",
        "6457ece51875fd4098795e3591e4d27276191ef22464d79e3b6ec926fe503d39",
        "683ea871f6db9ccd051c50238e0fc181af53f48553ff139ada647e705e77fde1",
        "6a8a286307d399a74092b387cab341ef0adf899b27e20fd2cc168bb12491675f",
        "6b8e61b951705e6acf652cc4d8f73f2eceecad9276061156a26c8b8613939f24",
        "6c6573bfc5210c71809d099f3e85d67f51e5ce261a917462a020a2cdc145adef",
        "6fdc476a9de2b440587bdecfb8cc69f04fb9b27c81da0a72ad145a114721eedc",
        "70243665492a2eea8458da67e334d6e5072bb68b7a934346f155e40efac78e29",
        "8220954784ea0d32672d14cde69c56501bde6e48ec4eb21fb85e7ebf15882fa3",
        "841ffd0bfe3a9d589bd3fb224841ff6886206bf1cb82335b89758fe7f669fb1e",
        "8581c9b5b9de550b326d8fdda9d93f2c33c6c75c5aee3fd7fbacf6a7013441e1",
        "8a51ded55d3bc20f641a73e8018fd553e41d783770c47a826fa70300e690fc9e",
        "9373baa79e0d9c81cf736a75d2ec4d1f110daa0d2d2bbebd0c316b9ccc14d05f",
        "940a0167abc9403cd82183ce1c4858133b0e7e133bc1673d433ed2ea829757e6",
        "96155bafc936fda7626494072d500e8093d120bb3a97e9630f947adf1f8c122a",
        "97f760bde82e6b1eea62bcc94a6ef2a34007804e379038b10237a625a4bf91ac",
        "9c66d33642434fdb9c291da4680e68eaf692be201d395da275681748a2299189",
        "a0ba4d9190e54677566f9629db94bd725c0666887e72432a153b759f4773cd87",
        "a50f4110ef257c1594d8d18c964e82d21876314fbe99993f91dee2c83cb8bc69",
        "aa1b2d4acdf398f36d0de178bdc2b092aa2b860a9b653c78c4cc2c8f2687e182",
        "bfdc30181e3e4026ffaa5e784d66ea726fc4a299d57145dd526d26f3b220916b",
        "c44a690a1017741b94f2dcde5fb03eaa6b45d7c652b8f021310744768d4ea7df",
        "ceab2bdf97e7187c35a5de9658442a6c5d0a3a5745449f296cebf871639b99c3",
        "d1bdf27a226a9aa9db25e5323e9e1f9a3c1ebd0dd0cf8ec5e5da8c7ca3908ea4",
        "dd393710cc1ce7375490e08afb05dcf42ee605f19e1a890555c50ecc44e634b9",
        "e606136d2eea56f1261b3277fa66553ea99859ad88e599b780203a4b5f9701ba",
        "e7d54722581942f4683d8e3a684278a65142400df5eeaf49fd773c6362bad04a",
        "e9987de33cc65c0161b06028bafa295092645c6126b28cca609a1bfb66f9b8f3",
        "eb659528c1a069ea62ff60c69d24c1ad31d589ddd0fb5f1e7308a5a7ad069c6f",
        "eb95adaca022b0b18c9fac827223ee0019163683f0d121e2341565b0d94a7931",
        "ec8b7d33750eb57ead9ddcb222d4bebc54275dc8985c4208169acea3a9bf0c33",
        "ef1f5c7809626bcf006c50b8e0b3c52129a74a81896dfc1161cf35707cdb8e2a",
        "f4ce414cb8603380437bf506d14d9b7a82307163bd4dab909c17f96c714ffed5",
        "fb06b8aa04f632e5870fde5b5d715206ea2f60b7c12b545d4fad335b9d4644a4",
        "fbb3079e9e2d7314bdf9963832fcc8f10d5299b2ec201698a9849928188ad47e",
    }),
}

# The sentences of AGENTS.md that send the agent to the tool list of
# TOOLS.md, as earlier releases wrote them (memU and Loom wording), and the
# sentence that replaces each.
SUPERSEDED_AGENTS_SENTENCES: dict[str, str] = {
    "Tools are listed in `TOOLS.md`; call them as `mcp__nerve__<name>`.":
        "Call Nerve's tools as `mcp__nerve__<name>`.",
    "Tools are listed in `TOOLS.md`; call Nerve's as `mcp__nerve__<name>` and "
    "Loom's as `mcp__loom__<name>`.":
        "Call Nerve's tools as `mcp__nerve__<name>` and Loom's as `mcp__loom__<name>`.",
    "The complete tool and feature reference is in `TOOLS.md`; the system prompt "
    "lists what is live in this session.":
        "Each session gets Nerve's tools with their descriptions.",
}

#: The library step of ``skill-extractor`` and of ``skill-reviser``, from the
#: root of the workspace. The prompt of the job names its file.
EXTRACTOR_LIBRARY_STEP = "config/cron/prompts/skill-extractor-library.md"
REVISER_LIBRARY_STEP = "config/cron/prompts/skill-reviser-library.md"
# The SHA-256 of each text of a library step that a release wrote. When a
# template changes, add the digest of the new text here
# (tests/test_workspace_upgrade.py fails until it is).
SHIPPED_LIBRARY_STEPS: dict[str, frozenset[str]] = {
    EXTRACTOR_LIBRARY_STEP: frozenset({
        "ef4699246faa2dff0e1f2f5b2c66f604aa03f22f8a6a2ecf19beddcfcf446da2",
    }),
    REVISER_LIBRARY_STEP: frozenset({
        "74ef4ee3d979018c97376811748a5aea129aca717883a00c351be5653d284770",
        "a01be4dcb2409460f3dbf0b82fcf2370a8f495dcd346e9526a4b6477501a0e8f",
    }),
}


def nerve_platform_span(text: str) -> tuple[int, int] | None:
    """The start and end offsets of the ``## Nerve platform`` section of a
    ``TOOLS.md`` text, without the whitespace at its end; ``None`` when the
    text has no such section."""
    offset = 0
    start: int | None = None
    end = len(text)
    for line in text.splitlines(keepends=True):
        if start is None:
            if line.rstrip() == NERVE_PLATFORM_HEADING:
                start = offset
        elif line.startswith("## "):
            end = offset
            break
        offset += len(line)
    if start is None:
        return None
    return start, start + len(text[start:end].rstrip())


def nerve_platform_section(text: str) -> str | None:
    """The ``## Nerve platform`` section of a ``TOOLS.md`` text, without the
    whitespace at its end; ``None`` when the text has none."""
    span = nerve_platform_span(text)
    return None if span is None else text[span[0]:span[1]]


def section_digest(section: str) -> str:
    return hashlib.sha256(section.encode("utf-8")).hexdigest()


def has_tool_list(text: str) -> bool:
    """Whether the ``## Nerve platform`` section of a ``TOOLS.md`` text has
    the grouped tool list (a ``### Tools`` heading)."""
    section = nerve_platform_section(text)
    return section is not None and any(
        line.rstrip() == TOOL_LIST_HEADING for line in section.splitlines()
    )


def current_nerve_platform(mode: str, memory_backend: str) -> str | None:
    """The ``## Nerve platform`` section that this release writes into the
    ``TOOLS.md`` of ``mode``, in the wording of ``memory_backend``."""
    from nerve.workspace import template_file

    text = template_file(mode, "TOOLS.md").read_text(encoding="utf-8")
    if memory_backend == "loom":
        from nerve.memory.loom_prompts import template_text

        text = template_text(f"{mode}/TOOLS.md", text)
    return nerve_platform_section(text)


def _shipped_mode(section: str, preferred: str | None) -> str | None:
    """The mode whose shipped sections include ``section``, ``preferred``
    first; ``None`` for a section that no release wrote."""
    digest = section_digest(section)
    modes = sorted(SHIPPED_NERVE_PLATFORM, key=lambda m: m != preferred)
    return next((m for m in modes if digest in SHIPPED_NERVE_PLATFORM[m]), None)


def upgraded_tools_md(text: str, memory_backend: str, mode: str | None) -> str | None:
    """``text`` with this release's ``## Nerve platform`` section, when its
    section is one that a release shipped and differs from this release's;
    ``None`` otherwise. ``mode`` is the workspace's mode, which decides when
    both modes shipped the same section."""
    span = nerve_platform_span(text)
    if span is None:
        return None
    section = text[span[0]:span[1]]
    shipped_mode = _shipped_mode(section, mode)
    if shipped_mode is None:
        return None
    current = current_nerve_platform(shipped_mode, memory_backend)
    if current is None or current == section:
        return None
    return text[:span[0]] + current + text[span[1]:]


def upgraded_agents_md(text: str) -> str | None:
    """``text`` with this release's sentence where it has one of
    :data:`SUPERSEDED_AGENTS_SENTENCES`; ``None`` when it has none."""
    new = text
    for old, current in SUPERSEDED_AGENTS_SENTENCES.items():
        new = new.replace(old, current)
    return None if new == text else new


def _read(path: Path) -> str | None:
    # Not read_text: that would read other line endings as "\n".
    try:
        return path.read_bytes().decode("utf-8")
    except (OSError, UnicodeDecodeError):
        return None


def _writes_refused(workspace: Path, path: Path, lockdown: bool) -> bool:
    """Under lockdown, and in a workspace that is a git repository, the
    reviewed files change through the repository: workspace sync refuses
    to merge while one has a local change."""
    if lockdown:
        return True
    from nerve.config import _is_within, workspace_reviewed_paths
    from nerve.sync_service import is_git_repo

    return is_git_repo(workspace) and any(
        _is_within(path, reviewed) for reviewed in workspace_reviewed_paths(workspace)
    )


def _write(path: Path, text: str) -> None:
    from nerve.utils.fs import atomic_write_text

    atomic_write_text(path, text, mode=None)


def current_library_step(step: str) -> str:
    """The text of the library step ``step`` that this release writes."""
    from nerve.workspace import template_file

    return template_file("cron", Path(step).name).read_text(encoding="utf-8")


def _write_library_step(workspace: Path, step: str, lockdown: bool) -> bool:
    """Write the library step ``step`` where it is missing or is what an
    earlier release wrote. Whether it was written."""
    path = workspace / step
    if not path.parent.parent.is_dir():
        return False  # no config/cron: the workspace is not set up yet
    current = current_library_step(step)
    if path.exists():
        held = _read(path)
        if held is None or held == current or section_digest(held) not in SHIPPED_LIBRARY_STEPS[step]:
            return False
    if _writes_refused(workspace, path, lockdown):
        return False
    try:
        path.parent.mkdir(exist_ok=True)
        _write(path, current)
    except OSError as e:
        logger.warning("Workspace: could not write %s: %s", path, e)
        return False
    logger.info("Workspace: wrote this release's %s", step)
    return True


def upgrade_workspace_files(
    workspace: Path, memory_backend: str, *, lockdown: bool = False, library: bool = False,
) -> list[str]:
    """Replace the parts of ``TOOLS.md`` and ``AGENTS.md`` that are still
    what an earlier release wrote, and with ``library`` (the agent can have a
    hosted skills library) write the library steps of the skill jobs (see
    the module docstring). Returns the names of the files that were written.
    A file that cannot be read or written is left as it is, with a log
    line."""
    from nerve.setup_writer import workspace_mode

    workspace = Path(workspace)
    written = [
        step for step in SHIPPED_LIBRARY_STEPS
        if library and _write_library_step(workspace, step, lockdown)
    ]
    tools_path = workspace / "TOOLS.md"
    tools = _read(tools_path)
    if tools is not None:
        new = upgraded_tools_md(tools, memory_backend, workspace_mode(workspace))
        if new is not None and not _writes_refused(workspace, tools_path, lockdown):
            try:
                _write(tools_path, new)
            except OSError as e:
                logger.warning("Workspace: could not write %s: %s", tools_path, e)
            else:
                tools = new
                written.append("TOOLS.md")
                logger.info(
                    "Workspace: the Nerve platform section of TOOLS.md was one that an "
                    "earlier release wrote; it now has this release's",
                )
        if has_tool_list(tools):
            logger.info(
                "Workspace: TOOLS.md has a grouped tool list (%s) that this release "
                "does not write; it is left as it is (nerve doctor)", TOOL_LIST_HEADING,
            )
            return written

    agents_path = workspace / "AGENTS.md"
    agents = _read(agents_path)
    if agents is None:
        return written
    new = upgraded_agents_md(agents)
    if new is None or _writes_refused(workspace, agents_path, lockdown):
        return written
    try:
        _write(agents_path, new)
    except OSError as e:
        logger.warning("Workspace: could not write %s: %s", agents_path, e)
        return written
    written.append("AGENTS.md")
    logger.info(
        "Workspace: AGENTS.md said that TOOLS.md lists the tools; "
        "it now has this release's sentence",
    )
    return written


def tool_list_warning(workspace: Path) -> str | None:
    """The ``nerve doctor`` line for a ``TOOLS.md`` that still has the
    grouped tool list; ``None`` without one."""
    text = _read(Path(workspace) / "TOOLS.md")
    if text is None or not has_tool_list(text):
        return None
    return (
        f"  [WARN] TOOLS.md has a grouped tool list ({TOOL_LIST_HEADING}) that this "
        "release does not write: every session loads it, and each tool's own "
        "description is the reference. Nerve replaces an unedited copy at start, "
        "except under lockdown or in a git workspace; remove an edited one by hand, "
        "see docs/setup.md (Workspace files after an upgrade)"
    )
