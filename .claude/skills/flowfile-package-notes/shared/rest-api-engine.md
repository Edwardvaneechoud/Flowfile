# rest_api/

From `shared/CLAUDE.md`.

`rest_api/` — `models.py` (wire), `fetch.py` (`fetch_rest_api`: pure httpx engine, JSON-only, flattened via `pl.json_normalize`).
Its `on_page` callback gets each request as sent and what came back, the last one with why the read stopped (`STOP_REASONS`).
**The secret never leaves the engine in text**: every trace entry and every `RestApiRequestError` (a failed request, a response that is no JSON) is built from the engine's own masked copy of the URL and headers (`SECRET_MASK`), never from httpx's messages, which repeat the URL with its query; keep new messages on that path.
Text the API itself answers is masked with `mask_secrets` over `secret_forms` (the secret as given, percent-encoded, and the Basic credential in base64), which the worker also runs over the first response before the drawer sees it; a form under `_SUBSTRING_MASK_MIN_CHARS` (4) is masked only where it is the whole string, since replacing it inside text would garble unrelated values and keys.
`describe_response` is the response's shape for the drawer's tree, `suggest_paths` the record and cursor paths it offers.
A sample (`sample_size` set, only the drawer's test request) stops connecting after `_SAMPLE_CONNECT_TIMEOUT_SECONDS` (10 s) and does not retry a connection it could not make, so an unreachable host fails in seconds; its 429/5xx retries and its read timeout are the settings' own, which core's sample route caps (`routes._cap_for_test_request`: 30 s, one retry) before sending them.
`first_request(settings, has_secret=)` builds the first request as its trace entry names it (method, url, headers, body, secret masked) from the read's own steps (`_authorized`, `_page_limits`, `_starting_body`, `_page_request`) without sending anything; core's sample route returns it in a failed test's 422 detail when the failure was the request's (`RestApiRequestError`), and answers the text of only this engine's failures (`RestApiRequestError`, `ValueError`) and unreachable compute, any other by its class name (`routes._sample_failure`), so keep a message meant for the drawer on one of those two classes.
