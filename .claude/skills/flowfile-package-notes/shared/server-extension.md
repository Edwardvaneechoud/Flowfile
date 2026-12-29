# server_extension.py

From `shared/CLAUDE.md`.

`server_extension.py` — the one module a server's own configuration names (`FLOWFILE_SERVER_EXTENSION`), loaded on first use and never because it is installed: hooks before the storage dir is read, around binding and serving, for routes, for who the server is to a controller, how people sign in, who else may call the worker, what opens a sealed credential, what each schema means for a flow saved into it (`save_places`, merged into `GET /catalog/save-places` by core's `catalog/save_places.py`) and the server's AI (`ai_policy()`, the policy in the shape of core's `ai/policy.py::AiPolicy`, read on every AI request so it answers from memory, and `ai_provider(name)`, a provider's key, address and models for everyone on the server; core stores neither and answers the key on no route) and where schedules made here run (`schedules_note(user_id)`, one sentence, `note` of the scheduler's status in core's `routes/catalog.py::_own_scheduler`, asked only while the server's own scheduler is not running) (`HOOKS`, each a no-op with no extension, which is every desktop).
Stdlib only, since both packages import it first; a named module that cannot be imported stops the process, and a storage dir an extension marked (`mark_storage_dir`) is served only with it loaded (`require_marked`).
`project_note(user_id, project)` says one line, with at most one link, about the project a person has open; core's `project/note.py` checks it for `GET /project/note` and the project panel shows it (`core/project-git-tracking.md`).
`sealed.py` carries the credentials an issuer seals to a run's servers and opens none itself: `_claims` asks the extension (`open_sealed`).
Tests use `tests/toy_server_extension.py` (`use(monkeypatch, extension)`).
