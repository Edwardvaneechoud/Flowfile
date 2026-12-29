# Prompt additions taken out in 2026-12

The pull request "Make the assistant keep the whole chat, send only what applies and check what it builds" (branch `feature/more-efficient-ai-context`, commit `4050d84ce`) first added many instructions to the prompts and then took 44 of them out, because they showed no effect when measured. Its commit message gives the number without a list; this is the list. All 44 were additions of that same pull request: no text that was in the prompts before it is on this list.

**39 of the 44 are absent from the pushed commit and 5 are in it.** Four came back when gaps in the trimmed version were closed (`q_formula_to_date`, `q_formula_to_number`, `p_fill_word_meaning`, `p_fill_name_the_choice`), and `r_undo_examples` came back after a measurement showed a loss. Each row was checked by looking for the text in the version with every addition and in the pushed commit.

The names are those of the measurement harness. "Quick path" is `ai/prompts/agent_one_call.md`.

## Quick path

| Name | What the text said | In the pushed commit |
|---|---|---|
| `q_person_said_meaning` | When the person said what a word or a number means to them, in the request or earlier in the chat, that is the meaning. | no |
| `q_rename_leaves_one_column` | A rename leaves one column; a new column beside the old one is no rename. | no |
| `q_do_no_more_than_asked` | Do what is asked and no more: rounding or renaming does not total or group, counting or totalling changes no value. | no |
| `q_join_row_per_match` | A join gives one row for every match, so a repeating key counts an amount several times; `.unique(["key"])` keeps one row per key. | no |
| `q_trim_fills_missing` | `trim_whitespace=True` alone also fills missing values, so write both fill arguments as False with it. | no |
| `q_formula_to_date` | `to_date` with and without a format; text that does not fit becomes missing, so read every way the values are written with `coalesce`. | yes, put back |
| `q_formula_to_number` | `to_number(replace(...))` for `1.234,56` and for `$1,234.56`. | yes, put back |
| `q_formula_format_date` | Year and month as one text is `format_date([d], '%Y-%m')`. | no |
| `q_per_month_say_which` | When the data holds more than one year and the request says only "per month", the first comment line says which grouping the script does. | no |
| `q_text_date_is_text` | A date of type String is text, on which `.dt.year()` and `.cast(ff.Date)` fail; make it a date with a formula first. | no |
| `q_text_number_formula_first` | A number of type String with a comma, currency sign or thousands separator is made a number with a formula first. | no |
| `q_facts_repeat_wording` | How to read the section on what the data holds: "N different values in M rows" means some are there more than once, "no value repeats" that each is there once. | no |
| `q_continue_from_last_step` | Continue from the last step that holds what the request needs, so an earlier rounding, filter or clean-up is not lost. | no |
| `q_handover_never_something_close` | Never send a script that does something close, the flow unchanged, or a comment that something is not available; naming a choice is not that. | no |

## Router

| Name | What the text said | In the pushed commit |
|---|---|---|
| `r_undo_examples` | The three examples under the UNDO RULE in `ai/intent_router.py`: "oops, revert the last change", "never mind, put it back the way it was", "undo the join I asked for this morning". | yes, put back |

## Data question (`ai/prompts/assistant_ask.md`)

| Name | What the text said | In the pushed commit |
|---|---|---|
| `a_ask_count_once_or_every_time` | An id can come back more than once in the frame; `.count()` counts it every time, `.n_unique()` once. | no |
| `a_ask_count_say_which` | Take the count the question asks for, and when it can mean both say which in the `# Assumes:` line. | no |
| `a_ask_join_repeats` | A join gives one row for every match, so a repeating lookup key makes a sum or count after it count rows more than once. | no |
| `a_ask_key_repeats_say` | When the sample rows or the notes about the data show that the key repeats, say in the `# Assumes:` line what was done about it. | no |
| `a_ask_per_month_say_which` | When the question says "per month" and no more, say in the `# Assumes:` line which of the two was built. | no |
| `a_ask_say_what_number_covers` | Say in the `# Assumes:` line what a number covers (only paid orders, one period, a discount taken off); never leave rows out without saying so. | no |

## Staged agent and Single-shot full

The `p_pl_` texts stood in `ai/prompts/planner.md`, in one section that is gone but for its rule on a step that falls short. The `p_plan_`, `p_classify_` and `p_fill_` texts stood in `stage_plan.md`, `stage_classify.md` and `stage_fill_settings.md`.

| Name | What the text said | In the pushed commit |
|---|---|---|
| `p_pl_word_meaning` | What a word or a number means (per month, active, revenue) is the person's to say; follow what they said in the request or the chat. | no |
| `p_pl_name_the_choice` | When they did not say, choose from the columns and name the choice in one extra sentence of the wrap-up, with the overdue-invoices example. | no |
| `p_pl_sort_after_join` | A join, cross join, fuzzy match, group by or unique may return rows in any order, so a sort the request asks for comes after them; only `sample` follows it. | no |
| `p_pl_sort_example` | The example "top customers with their share of the total": group_by, cross_join, formula, sort last. | no |
| `p_pl_join_one_row_per_match` | A join gives one row for every match, so a key that repeats on the lookup side counts a row twice; whether that is wanted is the person's to say. | no |
| `p_pl_join_unique_remedy` | When they said once, a `unique` on the key before the join keeps one row per key, any one unless its strategy is first or last. | no |
| `p_pl_join_say_which` | When they did not say and the key repeats, say in the wrap-up which of the two was built. | no |
| `p_pl_count_skips_missing` | A count of a column skips its missing values, so counting the group column gives 0 for the blank group. | no |
| `p_pl_month_number` | A month number is the same in every year, so a group on the month alone adds the years together; which is meant is the person's to say. | no |
| `p_pl_rate_or_percentage` | A rate may be written as 0.05 or as 5 and the column's name does not say; read its values before calculating with it. | no |
| `p_pl_rate_say_which` | When no values can be read, go on and say in the wrap-up which one was taken. | no |
| `p_pl_already_so` | When the person says the result is wrong, read the step they name or selected, else the last step of that branch, not one in the middle. | no |
| `p_plan_sort_last` | Order does not survive a join, so plan the sort as the last step of its branch. | no |
| `p_plan_join_one_row_per_match` | A join gives one row for every match; whether a row counts once or once per match is the person's to say, and a `unique` before the join keeps one row per key. | no |
| `p_plan_join_name_which` | When the key repeats and they did not say, name under the plan's caveats which of the two it does. | no |
| `p_plan_word_meaning` | What a word means is the person's to say; follow what they said. | no |
| `p_plan_name_the_choice` | When they did not say, choose from the columns and name the choice under the plan's caveats. | no |
| `p_plan_month_number` | A month number is the same in every year; which grouping is meant is the person's to say. | no |
| `p_plan_not_what_they_asked` | When the person says the result is not what they asked for, plan from the step they name or selected, else from the last step of that branch. | no |
| `p_classify_already_so` | When the person says the result is not sorted or a column is missing, look at the step they name or selected, else the last step of that branch. | no |
| `p_classify_sort_before_join` | A sort before a join or cross join does nothing for the result, so the fix is an add of a sort after the last step, not `other`. | no |
| `p_fill_word_meaning` | What a word or a number means is the person's to say; follow what they said. | yes, put back |
| `p_fill_name_the_choice` | When they did not say, do not stop to ask; choose, and name the choice in one more sentence, with the overdue-invoices example. | yes, put back |

Some facts still stand in another prompt or in other words. `stage_fill_settings.md` has parts on counts and missing values, on rates and percentages and on month numbers, for the step types they are about, and `agent_one_call.md` still asks for the reading of a join on a key that repeats to be named in the first comment line.

## What was measured

A search took additions out in groups and kept a removal when the score of that place's test set did not drop. So there is a result per set and none per text. Every run used one model, OpenAI `gpt-6-luna`.

"Full" has every addition in. "Trimmed" is the version after the gaps were closed, so the four texts above are in it and the undo examples are not, except in the last table.

**Held-out set**: 42 requests to build something, written and checked by agents that saw neither the prompts nor the other cases, three runs each; nothing was tuned on it. A difference of about 6 points is within the noise from run to run, so full against trimmed is not established either way.

| | Before the pull request (main) | Full | Trimmed |
|---|---|---|---|
| Right answers, of 126 | 104 (83%) | 110 (87%) | 115 (91%) |
| Billed tokens per request | 3,038 | 2,619 | 2,656 |
| Named the reading it built, of 24 | 5 | 14 | 13 |

**Tuned sets**: the prompts were developed on these, so the scores are a ceiling. The router, the data question and the step-by-step path were measured on such sets only. "First run" is an earlier run of the version with all 44 out, before the gaps were closed; its raw files are lost and only the summary lines remain.

| Right answers | Full, first run | All 44 out, first run | Full | Trimmed |
|---|---|---|---|---|
| Building requests | 250 of 258 | 250 of 258 | 247 of 255 | 250 of 255 |
| Router, first set | 69 of 72 | 70 of 72 | 69 of 72 | 67 of 72 |
| Router, second set | 45 of 46 | 46 of 46 | 46 of 46 | 43 of 46 |
| Data questions | 49 of 51 | 50 of 51 | 50 of 51 | 51 of 51 |
| Data questions, named its reading | 14 of 27 | 12 of 27 | 12 of 27 | 8 of 27 |
| Step-by-step path | 142 of 189 | 137 of 189 | 139 of 189 | 139 of 189 |

The one count that went down in both runs for the data question is how often the reply named the reading it chose, which is what several of the removed texts asked for. The step-by-step path was 5 answers lower in the first run and equal in the second.

**The undo examples.** The router fell without them and came back with them, on the two router sets together (two runs per message, four with the examples back):

| | Full | Without the examples | With them back |
|---|---|---|---|
| First set | 69 of 72 | 67 of 72 | 138 of 144 |
| Second set | 46 of 46 | 43 of 46 | 90 of 92 |
| Share right | 97.5% | 93.2% | 96.6% |

## What is not known

- What any single text does. A text in a group that showed no effect may help alone, or help on a request no set holds.
- What a smaller model does. `gpt-6-luna` counts as a strong model (`ai/providers/strength.py`), while `planner.md` and the `stage_*.md` prompts also serve small ones. The 21 staged texts that stayed out were never measured on the models that need the scaffolding most, nor on a held-out set. When such a model makes a mistake one of them names, put that text back and measure.
- How to repeat it from this repository. The case sets and the harness are not in it; they are in the maintainer's work folder. One case of the save set was lost in a restart (9 cases before, 8 after), which is why the building sets have 258 answers in the first run and 255 in the second.
