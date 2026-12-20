---
name: flowfile-package-notes
description: The full text of the long entries in each Flowfile package guide (the CLAUDE.md of flowfile_core, flowfile_frontend, flowfile_worker, shared, flowfile_frame, flowfile_wasm and kernel_runtime), one file per entry. Use when a package guide entry ends in an arrow and a file name and you are about to change, or review a change to, what that entry covers, or when a feature adds detail that belongs in one of these files.
---

# Flowfile package notes

A package's `CLAUDE.md` loads in full whenever a session works in that package, so its long
entries are kept as short forms: what the entry covers and the rules that are easy to break. An
entry that ends in → `name.md` has its full text here, in the folder of its package:

| Guide | Folder |
|---|---|
| `flowfile_core/CLAUDE.md` | `core/` |
| `flowfile_frontend/CLAUDE.md` | `frontend/` |
| `flowfile_worker/CLAUDE.md` | `worker/` |
| `shared/CLAUDE.md` | `shared/` |
| `flowfile_frame/CLAUDE.md` | `frame/` |
| `flowfile_wasm/CLAUDE.md` | `wasm/` |
| `kernel_runtime/CLAUDE.md` | `kernel_runtime/` |

The package guide is the index: find the entry there, then read only the file it names. Do not
read a whole folder. Each file has one sentence per line, so a change is a small diff.

Each file opens with the guide it came from, and its paths are relative to that guide's package
directory, as in the guide: `flowfile_worker/routes.py` in a `worker/` file is
`flowfile_worker/flowfile_worker/routes.py` from the repo root. A file named with `.md` alone is
another file in the same folder.

## Keeping the files and the guides in step

- New detail about something an entry covers goes into its file here. Change the short form in
  the guide only when what the entry covers, or one of the rules it names, changes.
- A new topic gets an entry of about 600 characters at most in the package guide. When it needs
  more, add a file here and end the entry with → `name.md`.
- The cap is for new entries and for short forms. Entries that were in a guide before the files
  existed and have none run up to about 1,200 characters (as of 2026-12-20). Leave them as they
  are; when one needs more detail, give it a file instead of growing it.
- A short form states nothing its file does not say. Where the two disagree, check the code and
  correct both.
