# REST API drawer

From `flowfile_frontend/CLAUDE.md`.

**REST API drawer** (`node-types/elements/restApiReader/`): one view, ordered as the request is built and read: method and URL, parameters and headers, body, authentication, **Test request**, Records, Pagination, the folded Advanced limits, Columns.
There is deliberately no simple/advanced switch: a field hidden by a view reads as forgotten.
`POST /rest_api/sample` answers the columns plus what the request sent and got (`SampleDebug`: `trace`, `response_tree`, `response_text`, `suggested_paths`; all `null` from a core with the compute protocol off, where the drawer falls back to the path chips), kept in `sample`, which is never saved with the node.
`RequestTrace.vue` shows the request as sent and **Copy as cURL**, for a failed test too when the request itself failed: core's 422 `detail` is `{message, request}` (`request` `null` when the failure was not the request's: no worker, a step after a good answer; `restApiView.ts::testFailure`, on `utils/apiDetail.ts::detailOf`, which reads a structured detail's `message`), the request kept in `failedRequest` and the panel reading **Request failed** with no Response block; core masks the secret as `REDACTED` and the drawer shows the secret's name in its place (`restApiView.ts::showSecret`, `toCurl` writes it as a variable).
`ResponseTree.vue` picks the record list and the next-page token by click (`treeRows`).
The Columns list folds flattened names on their dotted parts (`columnRows`, groups folded at first, a lone child group shown as one step, `Unfold all`); which groups are open is a view preference, never saved.
The record path is filled in only on a node's first test and only while empty; paging is offered (**Read all pages**), never switched on.
`syncToModel` saves a GET with the token sent as a query parameter, since the engine refuses a body token without POST; nothing resets a field while the drawer is open.
The token's send row shows a GET as a query parameter without changing the stored choice (`cursorSendLocation`), and the line under it spells what each next request carries (`nextRequestExample`).
Labels are short nouns (Token location, Token path, Send as, Parameter name); what a field expects is the hover text of the info icon beside its label, with a small example under it (`FieldInfo.vue`; texts and examples in `restApiView.ts::FIELD_HELP`, `options: true` for rows whose left side is a dropdown option and not a value to type), and the lines under a field are kept for warnings and the token example.
Pure logic and its tests: `restApiView.ts` / `restApiView.test.ts`.
