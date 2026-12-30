# Examples of the library contract

The JSON and tar files here are the examples of the library contract of
the control plane, as committed there, with invented data only. The tests
of `nerve/skills/library*.py` read them.

## The wide version

`archive_wide.json`, `archive_wide.tar` and `propose_change_image.json`
hold one version with a file of each kind:

- `SKILL.md`, and `guide.md` beside it;
- `docs/a/b/c/deep.md`, a path of 5 names (the deepest);
- `assets/logo.svg`, a text file;
- `assets/dot.png`, a PNG image of 1 x 1 pixel (70 bytes).

`archive_wide.json` lists the files in byte order of their paths. The
`content` of a text file is its text, and the `content` of the image is the
standard base64 of its bytes (RFC 4648 section 4, with padding). `digest`
and `size` are the SHA-256 and the size of `archive_wide.tar`.

`archive_wide.tar` is the archive that the control plane builds from these
files: USTAR headers of regular files in byte order of path, mode 0644,
time 0, owner 0, the device numbers as octal zeros, then two zero blocks
and no padding to a full record. The helper `_archive` of
`tests/test_skill_library.py` builds the same bytes, and a test checks
this.

`propose_change_image.json` holds the arguments of a proposal with the
same files, in the same form.
