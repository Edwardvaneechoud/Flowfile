---
name: flowfile-package-notes
description: The full text of the long entries in each Flowfile package guide (the CLAUDE.md of flowfile_core, flowfile_frontend, flowfile_worker, shared, flowfile_frame, flowfile_wasm and kernel_runtime), one file per entry. Use when a package guide entry ends in an arrow and a file name and you are about to change what that entry covers, or when a feature adds detail that belongs in one of these files.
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

## Keeping the files and the guides in step

- New detail about something an entry covers goes into its file here. Change the short form in
  the guide only when what the entry covers, or one of the rules it names, changes.
- A new topic gets an entry of about 600 characters at most in the package guide. When it needs
  more, add a file here and end the entry with → `name.md`.
- A short form states nothing its file does not say. Where the two disagree, check the code and
  correct both.
