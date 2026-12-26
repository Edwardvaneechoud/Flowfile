"""What the ask and the table finder are told about the chat a question was asked in, and what the ask's prompt
states as fact: read from the prompts and the functions that build the chat section, with no model and no worker."""

from flowfile_core.ai.memory import ChatTurn
from flowfile_core.assistant import ask, find_tables


def test_the_ask_is_told_not_to_guess_only_when_part_of_the_chat_is_not_shown_and_the_finder_never():
    short = [ChatTurn(role="user", content="How do I join them?"), ChatTurn(role="assistant", content="On id.")]
    long_reply = [short[0], ChatTurn(role="assistant", content="w" * (ask.TURN_CHARS + 1))]
    many = [ChatTurn(role="user", content="w" * 900)] * 40

    whole, cut, left_out = (ask.turns_to_send(chat, True, []) for chat in (short, long_reply, many))

    assert ask.not_shown_note(whole) == "" and ask.not_shown_note(ask.turns_to_send([], True, [])) == ""
    assert ask.not_shown_note(cut) == ask.not_shown_note(left_out) == ask.NOT_SHOWN
    assert left_out.left_out > 0 and cut.cut and not cut.left_out
    # the section the finder and the failed-run fix read too never holds it: they read no {"answer": ...} block
    for memory in (whole, cut, left_out):
        assert ask.NOT_SHOWN not in ask.chat_so_far(memory)
    assert ask.chat_so_far(left_out).splitlines()[1].endswith("earlier messages are left out.)")
    prompt = ask.system_prompt()
    assert "do not guess it" not in prompt and "12 earlier messages" not in prompt
    assert "Older messages may be left out or cut short" in prompt and "the last turns of the chat" not in prompt


def test_the_ask_is_told_not_to_guess_when_the_data_rule_kept_a_reply_back():
    ideas = ChatTurn(role="assistant", content="You could total the amount per region or count the open orders.")
    chat = [ChatTurn(role="user", content="What could I ask?"), ideas]
    no_data = [chat[0], ChatTurn(role="assistant", content="Ask for a total.", values=False)]

    sent, held = ask.turns_to_send(chat, True, []), ask.turns_to_send(chat, False, [])
    named = ask.turns_to_send(chat, True, ["amount"])

    # the whole chat goes: nothing is said
    assert (len(sent.turns), sent.held_back, ask.not_shown_note(sent)) == (2, False, "")
    # values off, or a reply that names a column kept from AI: the reply stays behind and the ask is told
    for memory in (held, named):
        assert [t.role for t in memory.turns] == ["user"] and (memory.left_out, memory.cut) == (0, False)
        assert memory.held_back and ask.not_shown_note(memory) == ask.NOT_SHOWN
    # a reply written with no data goes with values off too, so nothing is kept back
    assert ask.not_shown_note(ask.turns_to_send(no_data, False, [])) == ""
    # also with no turn left to show
    assert ask.not_shown_note(ask.turns_to_send([ideas], False, [])) == ask.NOT_SHOWN
    assert ask.NOT_SHOWN not in ask.chat_so_far(held)


def test_the_asks_chat_section_cuts_the_older_replies_and_keeps_the_persons_words_lists_and_newest_turns():
    meaning = "By active I mean a customer with two or more orders. " + "w" * 500
    ideas = "Two ideas:\n1. Total per region: " + "w" * 200 + "\n2. Orders per month: " + "w" * 200
    chat = [
        ChatTurn(role="user", content=meaning),
        ChatTurn(role="assistant", content="r" * 800),
        ChatTurn(role="user", content="what else?"),
        ChatTurn(role="assistant", content=ideas),
        ChatTurn(role="user", content="and the newest?"),
        ChatTurn(role="assistant", content="n" * 800),
        ChatTurn(role="user", content="ok"),
        ChatTurn(role="assistant", content="m" * 800),
    ]

    sent = ask.turns_to_send(chat, True, [])
    section = ask.chat_so_far(sent)

    assert meaning in section and ideas.splitlines()[2] in section
    assert "n" * 800 in section and "m" * 800 in section
    assert "r" * 800 not in section and "r" * 237 + "..." in section
    assert len(section) < sum(len(t.content) for t in chat) - 400
    # the cut is said: the ask is told not to guess what it cannot see
    assert sent.cut and ask.not_shown_note(sent) == ask.NOT_SHOWN
    # a short chat is not touched
    assert ask.turns_to_send(chat[-4:], True, []).whole


def test_the_ask_prompt_states_how_month_numbers_behave_and_takes_what_the_person_said_a_word_means():
    prompt = ask.system_prompt()

    # a fact about the calls stays
    assert "`.dt.month()` gives 1 to 12, the same in every year" in prompt
    # no row is picked for the person, and no reading of "per month" or of "that" is fixed
    assert '.unique(["id"], keep="first")' not in prompt
    assert "keeps that answer's filters" not in prompt
    assert "# Assumes: per month is each month of each year on its own" in prompt
    # what the person said a word means is the reading
    assert "When `## The chat so far` holds what a word means to the person, that is the reading." in prompt
    # the marks on a turn explain themselves
    assert "marked as in another flow" not in prompt


def test_the_ask_prompt_holds_no_recipe_that_reads_per_month_for_the_person():
    """The check ``tests/ai/test_staged_step_edits.py`` cannot make for this file: the phrases it looks for were never
    in it."""
    prompt = ask.system_prompt()

    # the recipe as main had it read "per month" as year and month for every question
    assert "A total per month: add" not in prompt
    [line] = [text for text in prompt.splitlines() if "`.dt.month()` gives 1 to 12" in text]
    # the fact first, then how each of the two groupings is written
    fact = line.index("`.dt.month()` gives 1 to 12, the same in every year.")
    each_year = line.index("A total per month of each year: add `.dt.year()` and `.dt.month()` columns, group by both")
    together = line.index("Group by the month alone only for the calendar month with the years together.")
    assert fact < each_year < together
    # the worked example that groups per month names its reading before its answer line
    start = prompt.index("How did revenue develop per month?")
    example = prompt[start : prompt.index("answer = ", start)]
    assert 'group_by(["year", "month"])' in example
    assert "# Assumes: per month is each month of each year on its own" in example
    # no other line of the prompt says what "per month" means
    for text in prompt.splitlines():
        assert '"per month" means' not in text.lower() and "per month is always" not in text.lower()


def test_the_finders_prompt_says_what_the_chat_section_holds_and_explains_no_mark():
    prompt = find_tables.system_prompt()

    assert "the chat the question was asked in, oldest first, one line each" in prompt
    assert "Older messages may be left out or cut short, and a reply may be left out." in prompt
    assert "the last turns of the chat" not in prompt
    # a catalog table is the same table whatever flow was open, so no line says a reply elsewhere was about other data
    assert "another flow" not in prompt and "12 earlier messages" not in prompt
