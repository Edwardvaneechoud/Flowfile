"""What an AI request remembers of the chat before it: the whole conversation, cut to a size and never to a count."""

from __future__ import annotations

import pytest
from pydantic import TypeAdapter

from flowfile_core.ai import memory
from flowfile_core.ai.memory import (
    ChatTurn,
    Turn,
    agent_prompt,
    earlier_turns,
    follow_up_prompt,
    later_request,
    latest_message,
    remember,
    said_since,
)

STAGED = "I staged a change to the flow. It adds a filter."


def _chat(pairs: int, reply: str = "Fine.") -> list[Turn]:
    return [t for i in range(pairs) for t in (Turn("user", f"question {i}"), Turn("assistant", reply))]


def test_a_conversation_that_fits_goes_whole_however_many_turns_it_has() -> None:
    chat = _chat(40)

    kept = remember(chat, 12_000, 2_000)

    assert kept.turns == chat and kept.left_out == 0


def test_old_replies_go_before_anything_the_person_said() -> None:
    chat = [Turn("user", "An active customer has two or more orders."), *_chat(20, "x" * 900)]

    kept = remember(chat, 4_000, 1_000)

    said = [t.content for t in kept.turns if t.role == "user"]
    assert said == [t.content for t in chat if t.role == "user"]
    assert sum(len(t.content) for t in kept.turns) <= 4_000
    assert kept.left_out > 0
    assert kept.turns[-1] == chat[-1]


def test_a_reply_is_shortened_before_it_is_left_out() -> None:
    chat = [Turn("assistant", "a" * 900), *_chat(2)]

    kept = remember(chat, 400, 1_000)

    assert kept.left_out == 0
    assert kept.turns[0].content.endswith("...") and len(kept.turns[0].content) <= memory.OLD_REPLY_CHARS


@pytest.mark.parametrize("room", [0, 10, 500, 1_500])
def test_the_room_holds_whatever_the_turns_are(room: int) -> None:
    chat = [Turn(role, "w" * 3_000) for role in ("user", "assistant") * 6]

    assert sum(len(t.content) for t in remember(chat, room, 2_000).turns) <= room


def test_what_became_of_a_change_is_joined_to_the_change() -> None:
    chat = [
        Turn("user", "keep paid orders"),
        Turn("assistant", STAGED),
        Turn("user", "[Rejected] use the settled ones"),
        Turn("user", "keep settled orders"),
        Turn("assistant", STAGED),
        Turn("user", "[Accepted] 1 step."),
    ]

    turns = remember(chat, 4_000, 1_000).turns

    assert [t.role for t in turns] == ["user", "assistant", "user", "user", "assistant"]
    assert "rejected this change" in turns[1].content and STAGED in turns[1].content
    assert turns[2].content == "I rejected that change: use the settled ones"
    assert "accepted this change" in turns[4].content and STAGED in turns[4].content


def test_a_reject_reason_is_kept_as_long_as_the_persons_other_words() -> None:
    chat = [Turn("assistant", STAGED), Turn("user", "[Rejected] 25 means 25 percent"), *_chat(20, "x" * 900)]

    kept = remember(chat, 3_000, 1_000)

    assert kept.left_out > 0 and Turn("user", "I rejected that change: 25 means 25 percent") in kept.turns


def test_a_turn_about_another_flow_or_a_change_taken_back_says_so() -> None:
    def said(*turns: ChatTurn) -> list[str]:
        return [t.content for t in remember(turns, 4_000, 1_000).turns]

    accepted = ChatTurn(role="user", content="[Accepted] Added 1 step: Read data.")
    accepted_there = accepted.model_copy(update={"elsewhere": "Old sales"})
    elsewhere = ChatTurn(role="assistant", content=STAGED, elsewhere=" Old\nsales ")
    [other] = said(elsewhere, accepted_there)
    [undone] = said(ChatTurn(role="assistant", content=STAGED, undone=True), accepted)
    [undone_by_line] = said(ChatTurn(role="assistant", content=STAGED), accepted.model_copy(update={"undone": True}))
    [answer] = said(ChatTurn(role="assistant", content="It has 3 steps.", elsewhere="Old sales"))

    assert other.startswith('(This was in another flow, "Old sales", not this one. The person accepted this change. ')
    assert other.endswith(f"What it did: Added 1 step: Read data.) {STAGED}")
    # the app says what it knows: where it was said and what the person pressed, not what a flow holds now
    assert "its files and steps" not in other and "it is in" not in other
    assert undone.startswith("(The person accepted this change and then took it back; it is not in the flow. ")
    assert undone_by_line == undone
    assert answer == '(This was in another flow, "Old sales", not this one.) It has 3 steps.'


def test_the_agent_is_told_what_to_do_with_a_mark_only_when_a_turn_carries_it() -> None:
    plain = [Turn("user", "A late delivery takes more than five days."), Turn("assistant", "Understood.")]
    staged = ChatTurn(role="assistant", content=STAGED)
    accepted = [*plain, staged, ChatTurn(role="user", content="[Accepted] Added 1 step: Filter.")]
    rejected = [*plain, staged, ChatTurn(role="user", content="[Rejected] another column")]
    taken_back = [*plain, staged, ChatTurn(role="user", content="[Accepted] Added 1 step: Filter.", undone=True)]
    elsewhere = [*plain, ChatTurn(role="assistant", content=STAGED, elsewhere="Stock")]
    accepted_line = [*plain, ChatTurn(role="user", content="[Accepted] Added 1 step: Sort.")]

    def told(chat: list) -> tuple[bool, bool, bool]:
        prompt = agent_prompt("sort by date", chat)
        assert "What the user said in it still holds" in prompt and memory.ONLY_LATEST in prompt
        assert "is not wanted" not in prompt and "took back is not in the flow either" not in prompt
        return memory.NOT_AGAIN in prompt, memory.NOT_FROM_ELSEWHERE in prompt, memory.ASK_WHEN_MISSING in prompt

    assert told(plain) == (False, False, False)
    assert told(accepted) == (True, False, False)
    assert told(accepted_line) == (True, False, False)
    assert told(rejected) == told(taken_back) == (False, False, False)
    assert told(elsewhere) == (False, True, False)
    assert remember(accepted, 4_000, 1_000).marks == {memory.ACCEPTED}
    assert remember(elsewhere, 4_000, 1_000).marks == {memory.ELSEWHERE}
    assert remember(taken_back, 4_000, 1_000).marks == remember(plain, 4_000, 1_000).marks == frozenset()


def test_a_change_accepted_in_another_flow_is_no_change_to_keep_from_building_again() -> None:
    there = ChatTurn(role="assistant", content=STAGED, elsewhere="Stock")
    accepted_there = [there, ChatTurn(role="user", content="[Accepted] Added 1 step: Filter.", elsewhere="Stock")]
    line_there = [ChatTurn(role="user", content="[Accepted] Added 1 step: Sort.", elsewhere="Stock")]
    here = [ChatTurn(role="assistant", content=STAGED), ChatTurn(role="user", content="[Accepted] Added 1 step.")]

    for chat in (accepted_there, line_there):
        prompt = agent_prompt("sort by date", chat)
        assert remember(chat, 4_000, 1_000).marks == {memory.ELSEWHERE}
        assert memory.NOT_AGAIN not in prompt and memory.NOT_FROM_ELSEWHERE in prompt
    # the turn still says what became of the change, and one accepted here beside it keeps its sentence
    assert "The person accepted this change." in agent_prompt("sort by date", accepted_there)
    assert remember([*accepted_there, *here], 4_000, 1_000).marks == {memory.ELSEWHERE, memory.ACCEPTED}


def test_older_replies_go_short_from_the_start_only_where_a_place_asks_for_it() -> None:
    said = "An active customer has two or more orders. " + "w" * 600
    ideas = "Three ideas:\n" + "\n".join(f"{i}. Idea {i}: " + "w" * 150 for i in range(1, 4))
    chat = [Turn("user", said), Turn("assistant", "a" * 900), Turn("user", "ideas?"), Turn("assistant", ideas)]
    chat += _chat(2, "b" * 900)

    whole = remember(chat, 16_000, 1_000)
    short = remember(chat, 16_000, 1_000, short_replies=True)

    assert whole.turns == chat and whole.whole
    # the reply before the newest four turns is cut; the person's words, the list and the newest turns are not
    assert [len(t.content) for t in short.turns] == [len(said), memory.OLD_REPLY_CHARS, 6, len(ideas), 10, 900, 10, 900]
    assert short.turns[1].content.endswith("...") and short.turns[3].content == ideas
    assert (short.left_out, short.cut, short.whole) == (0, True, False)
    # a chat of the newest turns only, or one whose older replies are short already, goes whole
    assert remember(chat[-4:], 16_000, 1_000, short_replies=True).whole
    assert remember(_chat(10), 16_000, 1_000, short_replies=True).whole
    # past its room the chat is cut as any other
    small = remember(chat, 1_500, 1_000, short_replies=True)
    assert sum(len(t.content) for t in small.turns) <= 1_500 and small.turns == remember(chat, 1_500, 1_000).turns


def test_a_mark_counts_only_for_a_turn_that_goes() -> None:
    old = [ChatTurn(role="assistant", content=STAGED, elsewhere="Stock"), *_chat(40, "x" * 900)]

    kept = remember(old, 3_000, 1_000)

    assert kept.left_out > 0 and not any("another flow" in t.content for t in kept.turns)
    assert memory.ELSEWHERE not in kept.marks


def test_the_agent_is_told_to_ask_and_not_guess_only_when_part_of_the_chat_is_not_shown() -> None:
    short = [Turn("user", "Call the total revenue."), Turn("assistant", "Will do.")]
    long_reply = [short[0], Turn("assistant", "w" * (memory.AGENT_TURN_CHARS + 1))]
    long_words = [Turn("user", "w" * (memory.AGENT_TURN_CHARS + 1)), short[1]]
    many = [Turn("user", f"{i} " + "w" * 1_900) for i in range(90)]

    whole, cut, left_out = (remember(chat, memory.AGENT_CHARS, memory.AGENT_TURN_CHARS) for chat in (short, long_reply, many))
    assert (whole.cut, whole.left_out, whole.whole) == (False, 0, True)
    assert (cut.cut, cut.left_out, cut.whole) == (True, 0, False)
    assert left_out.left_out > 0 and not left_out.whole

    assert memory.ASK_WHEN_MISSING not in agent_prompt("go on", short)
    for chat in (long_reply, long_words, many):
        assert memory.ASK_WHEN_MISSING in agent_prompt("go on", chat)
    # the caller knows of a reply that may not go, or an answer shown on a card
    assert memory.ASK_WHEN_MISSING in agent_prompt("go on", short, unseen=True)


def test_a_follow_up_is_told_the_same_only_when_it_applies() -> None:
    short = [Turn("user", "Big is 100 or more."), Turn("assistant", "Noted.")]
    elsewhere = [*short, ChatTurn(role="assistant", content=STAGED, elsewhere="Stock")]
    long_reply = [short[0], Turn("assistant", "w" * (memory.AGENT_TURN_CHARS + 1))]

    def told(chat: list, unseen: bool = False) -> tuple[bool, bool]:
        prompt = follow_up_prompt("keep the big ones", chat, unseen)
        assert prompt.startswith("This was said in the chat since your last run began, oldest first; it still holds")
        return memory.NOT_FROM_ELSEWHERE in prompt, "you cannot see here or above, say so and ask" in prompt

    assert told(short) == (False, False)
    assert told(elsewhere) == (True, False)
    assert told(long_reply) == told(short, unseen=True) == (False, True)


IDEAS = "Three ideas:\n" + "\n".join(f"{i}. Idea {i}: " + "w" * 150 for i in range(1, 4))


def test_an_offered_list_is_kept_whole_or_left_out_and_the_newest_ones_outlast_the_other_replies() -> None:
    other = "1. Read it\n2. Sort it\n" + "w" * 900
    chat = [
        Turn("assistant", other),
        Turn("user", "give me ideas"),
        Turn("assistant", f"Sure, happy to help.\n\n{IDEAS}\n\nWhich one? " + "z" * 300),
        *_chat(10, "x" * 900),
    ]

    kept = remember(chat, 3_200, 1_000)

    replies = [t.content for t in kept.turns if t.role == "assistant"]
    assert f"Sure, happy to help.\n\n{IDEAS}\n..." in replies and other not in replies
    for room in range(500, 6_000, 250):
        cut = [t.content for t in remember(chat, room, 1_000).turns if "Idea 1" in t.content]
        assert all("Idea 3: " + "w" * 150 in text for text in cut), room


def test_a_list_longer_than_a_turn_goes_whole_and_a_very_long_one_ends_after_an_item_and_says_so() -> None:
    long = "\n".join(f"- item {i} " + "w" * 90 for i in range(20))
    endless = "\n".join(f"- item {i} " + "w" * 90 for i in range(100))

    assert remember([Turn("assistant", long)], 12_000, 1_000).turns == [Turn("assistant", long)]
    [cut] = remember([Turn("assistant", endless)], 12_000, 1_000).turns
    *items, last = cut.content.splitlines()
    assert len(cut.content) <= memory.LIST_CHARS and last == "(The rest of this list is left out.)"
    assert all(item.endswith("w" * 90) for item in items)


def test_a_long_chat_stays_within_the_agents_size_and_keeps_what_the_person_said_first() -> None:
    chat = [Turn("user", "Money columns end in _eur."), *_chat(120, "r" * 310)]

    prompt = agent_prompt("go on", chat)

    assert "Money columns end in _eur." in prompt and len(prompt) < memory.AGENT_CHARS + 4_000


def test_a_decision_line_with_no_change_before_it_stays_a_turn() -> None:
    assert remember([Turn("user", "[Accepted] 1 step.")], 100, 100).turns == [
        Turn("user", "I accepted a change: 1 step.")
    ]


def test_the_agents_prompt_frames_the_chat_and_gives_its_parts_back() -> None:
    chat = [Turn("user", "Call the total revenue."), Turn("assistant", "Will do.")]

    prompt = agent_prompt("Total the amount per region", chat)

    assert "User: Call the total revenue." in prompt and "Assistant: Will do." in prompt
    assert latest_message(prompt) == "Total the amount per region"
    assert earlier_turns(prompt) == 2
    assert agent_prompt("Total the amount", []) == "Total the amount"
    assert earlier_turns("Total the amount") == 0


def test_the_agents_prompt_says_how_many_messages_are_left_out() -> None:
    prompt = agent_prompt("go on", [Turn("user", f"{i} " + "w" * 1_900) for i in range(90)])

    assert "earlier messages are left out.)" in prompt
    assert len(prompt) < memory.AGENT_CHARS + 4_000


def test_a_follow_up_reads_only_what_was_said_after_the_message_its_session_ran_for() -> None:
    ran = [Turn("user", "What is a big order?"), Turn("user", "[Agent] add a filter"), Turn("assistant", STAGED)]
    talked = [Turn("user", "[Accepted] 1 step."), Turn("user", "Big is 100 or more."), Turn("assistant", "Noted.")]

    assert said_since(ran, "add a filter") == []
    assert said_since([*ran, *talked], "please add a filter") == []
    assert said_since([*ran, *talked], "clean it\nadd a filter") == [ran[-1], *talked]
    assert said_since([*ran, *talked], "another message") == []

    prompt = follow_up_prompt("keep the big ones", said_since([*ran, *talked], "add a filter"))
    assert "User: Big is 100 or more." in prompt and "What is a big order?" not in prompt
    assert "accepted this change" in prompt and latest_message(prompt) == "keep the big ones"
    assert follow_up_prompt("keep the big ones", []) == "keep the big ones"


def test_a_later_turn_with_the_same_words_is_not_taken_for_the_run() -> None:
    chat = [
        Turn("user", "clean it"),
        Turn("assistant", "Should I drop duplicates?"),
        Turn("user", "[Agent] yes"),
        Turn("assistant", STAGED),
        Turn("user", "Net sales excludes returns. Next?"),
        Turn("assistant", "Shall I explain?"),
        Turn("user", "yes"),
        Turn("assistant", "ok"),
    ]

    assert said_since(chat, "clean it\nyes", 2) == chat[3:]


def test_a_decision_made_after_a_question_is_joined_to_the_change_it_is_about() -> None:
    chat = [
        Turn("assistant", STAGED),
        Turn("user", "Why a filter?"),
        Turn("assistant", "Because Rome is a city."),
        Turn("user", "[Accepted] Added 1 step: Filter."),
        Turn("user", "I accepted a change: Added 1 step: Sort."),
    ]

    turns = remember(chat, 4_000, 1_000).turns

    assert turns[0].content == f"(The person accepted this change. What it did: Added 1 step: Filter.) {STAGED}"
    assert [t.content for t in turns[1:]] == [chat[1].content, chat[2].content, chat[4].content]


def test_a_decision_goes_to_the_run_with_its_change_id_whatever_was_staged_after_it() -> None:
    a = ChatTurn(role="assistant", content=f"{STAGED} A.", elsewhere="A", change="a1")
    b = ChatTurn(role="assistant", content=f"{STAGED} B.", change="b2")
    accepted = ChatTurn(role="user", content="[Accepted] 1 step added.", elsewhere="A", change="a1", undone=True)

    first, second = (t.content for t in remember([a, b, accepted], 4_000, 1_000).turns)
    assert "accepted this change and then took it back; it is not in that flow" in first and first.endswith("A.")
    assert second == b.content

    alone, line = (t.content for t in remember([b, accepted], 4_000, 1_000).turns)
    assert alone == b.content and "I accepted a change: 1 step added." in line and line.startswith('(About another flow, "A"')


def test_a_decision_without_an_id_goes_to_the_newest_run_of_its_own_flow() -> None:
    a = ChatTurn(role="assistant", content=f"{STAGED} A.", elsewhere="A")
    b = ChatTurn(role="assistant", content=f"{STAGED} B.")
    accepted = ChatTurn(role="user", content="[Accepted] 1 step added.", elsewhere="A")

    first, second = (t.content for t in remember([a, b, accepted], 4_000, 1_000).turns)
    assert "accepted this change" in first and second == b.content
    with_id = b.model_copy(update={"change": "b2"})
    line = accepted.model_copy(update={"elsewhere": None})
    assert [t.content for t in remember([with_id, line], 4_000, 1_000).turns] == [
        b.content,
        "I accepted a change: 1 step added.",
    ]


def test_a_change_id_is_cut_or_dropped_and_never_refused() -> None:
    assert ChatTurn(role="user", content="x", change="i" * 200).change == "i" * 64
    assert [ChatTurn(role="user", content="x", change=c).change for c in (7, " ", None, ["a"])] == [None] * 4


def test_a_long_reply_with_a_list_keeps_what_it_said_before_the_list_and_marks_what_is_left_out() -> None:
    listed = "Two things to check:\n- the discount column\n- the refunds"
    proposal = "Call the column average_discount_pct. " + "w" * 1_000
    [turn] = remember([Turn("assistant", f"{proposal}\n\n{listed}")], 12_000, 1_000).turns

    assert turn.content.startswith("Call the column average_discount_pct.") and turn.content.endswith(f"...\n\n{listed}")
    staged = ChatTurn(role="assistant", content=f"{STAGED}\n- one\n- two\n\n" + "z" * 900, undone=True)
    kept = remember([staged, *_chat(10, "x" * 900)], 3_500, 1_000).turns
    assert any("took it back; it is not in the flow" in t.content and t.content.endswith("...") for t in kept)


@pytest.mark.parametrize("room", [3_000, 4_000])
def test_the_newest_replies_give_way_before_the_persons_newest_words(room: int) -> None:
    rule = Turn("user", "From now on high-value means 300, not 500.")
    ideas = Turn("assistant", "\n".join(f"{i}. " + "w" * 95 for i in range(1, 41)))

    kept = remember([rule, ideas], room, 1_000)
    assert kept.turns[0] == rule and kept.left_out == 0 and "The rest of this list" in kept.turns[1].content
    assert len(kept.turns[1].content) <= room // 2

    words = Turn("user", "u" * 900)
    replies = [Turn("assistant", c * 900) for c in "ab"]
    turns = remember([words, replies[0], words, replies[1]], 2_100, 1_000).turns
    assert turns[0] == turns[-2] == words and turns[-1].content.endswith("...")
    assert sum(len(t.content) for t in turns) <= 2_100


def test_a_decision_line_sent_on_its_own_says_that_it_was_taken_back() -> None:
    line = ChatTurn(role="user", content="[Accepted] 1 step added.", undone=True)

    [said] = memory.joined([line])
    assert said.content == "I accepted a change: 1 step added. (Taken back since; it is not in the flow.)"
    [typed] = memory.joined([line.model_copy(update={"content": "add a step"})])
    assert typed.content == "add a step"


def test_a_list_is_looked_for_in_no_more_than_a_bounded_part_of_a_turn(monkeypatch: pytest.MonkeyPatch) -> None:
    given: list[int] = []
    real = memory.offers_list
    monkeypatch.setattr(memory, "offers_list", lambda text: given.append(len(text)) or real(text))
    endless = "1. " * 20_000
    chat = [Turn("user", endless), Turn("assistant", endless), Turn("user", "go"), Turn("assistant", endless)]

    remember(chat, 12_000, 1_000)
    remember(chat, 12_000, 1_000, short_replies=True)
    agent_prompt("go on", chat)
    later_request("go on", chat)

    assert given and max(given) <= memory.TURN_MAX_CHARS


@pytest.mark.parametrize(
    ("text", "offers"),
    [
        ("Try 1. a total per city 2. the top cities", True),
        ("1) a\n2) b", True),
        ("1. only one", False),
        ("1. 2. ", False),
        ("2. b 1. a", False),
        ("version 1.2 and v2. now", False),
        ("1. " * 5, False),
        ("1. " * 5 + "2. x", True),
    ],
)
def test_a_list_written_within_a_line_is_still_found(text: str, offers: bool) -> None:
    assert memory.offers_list(text) is offers


def test_a_request_takes_so_much_of_a_turn_and_so_many_turns_and_refuses_none() -> None:
    sent = [{"role": "user", "content": f"{i} " + "w" * 20_000} for i in range(memory.HISTORY_MAX_TURNS + 5)]

    taken = TypeAdapter(memory.History).validate_python(sent)

    assert len(taken) == memory.HISTORY_MAX_TURNS and taken[0].content.startswith("5 ")
    assert {len(turn.content) for turn in taken} == {memory.TURN_MAX_CHARS}


def test_decisions_on_many_changes_each_go_to_the_newest_one_that_waits() -> None:
    staged = [ChatTurn(role="assistant", content=f"{STAGED} {i}") for i in range(3)]
    elsewhere = ChatTurn(role="assistant", content=STAGED, elsewhere="Stock")
    accepted = ChatTurn(role="user", content="[Accepted] first")
    rejected = ChatTurn(role="user", content="[Rejected]")

    turns = [t.content for t in memory.joined([*staged, elsewhere, accepted, rejected])]

    assert len(turns) == 4
    assert turns[0] == f"{STAGED} 0" and "rejected this change" in turns[1]
    assert "What it did: first" in turns[2] and "another flow" in turns[3]


def test_of_a_long_chat_the_later_calls_get_the_persons_words_where_a_plan_is_enough_else_a_smaller_chat() -> None:
    chat = [
        Turn("user", "An active customer has two or more orders."),
        Turn("assistant", "Understood. " + "r" * 900),
        Turn("user", "Give me ideas"),
        Turn("assistant", IDEAS),
        *_chat(12, "x" * 900),
        ChatTurn(role="assistant", content=STAGED),
        ChatTurn(role="user", content="[Accepted] Added 1 step: Sort."),
    ]

    later = later_request("build the third idea", chat)

    for request in (later.planned, later.unplanned):
        assert "User: An active customer has two or more orders." in request
        assert latest_message(request) == "build the third idea"
    assert "Assistant:" not in later.planned and len(later.planned) < 1_500
    assert IDEAS in later.unplanned and memory.NOT_AGAIN in later.unplanned
    assert f"What it did: Added 1 step: Sort.) {STAGED}" in later.unplanned
    assert memory.ASK_WHEN_MISSING in later.unplanned
    assert len(later.unplanned) < memory.LATER_CHARS + 1_500 < len(agent_prompt("build the third idea", chat))
    alone = later_request("sort it", [])
    assert (alone.planned, alone.unplanned) == ("sort it", "sort it")


@pytest.mark.parametrize("unseen", [True, False])
def test_a_chat_that_fits_goes_to_the_later_calls_of_a_run_as_the_first_one_read_it(unseen: bool) -> None:
    chat = [*_chat(6, "x" * 700), Turn("user", "What is a big order?")]

    started, followed = (later_request("go on", chat, unseen, since=since) for since in (False, True))

    assert started.planned == started.unplanned == agent_prompt("go on", chat, unseen)
    assert followed.planned == followed.unplanned == follow_up_prompt("go on", chat, unseen)


def test_a_definition_outlasts_the_questions_when_the_persons_words_are_cut() -> None:
    questions = [Turn("user", f"what is in column {i} " + "w" * 90 + "?") for i in range(100)]
    chat = [Turn("user", "25 means 25 percent."), *questions]

    for later in (later_request("add the discount", chat).planned, later_request("add the discount", chat).unplanned):
        assert "25 means 25 percent." in later and "what is in column 99" in later
        assert "what is in column 0 " not in later and "earlier messages are left out.)" in later
        assert memory.ASK_WHEN_MISSING in later and len(later) < memory.LATER_CHARS + 1_500


@pytest.mark.parametrize("newest", ["a list", "plain", "the person's"])
@pytest.mark.parametrize("words", [200, 1_900])
def test_the_later_calls_cut_every_reply_before_any_of_the_persons_words(words: int, newest: str) -> None:
    long_list = "What I found:\n" + "\n".join(f"{i}. ITEM {i} " + "w" * 65 for i in range(1, 46))
    chat = [
        Turn("user", "Big means 731 or more."),
        Turn("assistant", "Noted."),
        Turn("user", "What is in here?"),
        Turn("user", "Keep it tidy. " + "o" * words),
        Turn("assistant", f"OLDER {'t' * 1_500}\n\n{long_list}"),
        Turn("user", "And there?"),
        Turn("assistant", f"NEWER {'t' * 1_500}" + (f"\n\n{long_list}" if newest != "plain" else "")),
        *([Turn("user", "Leave the returns out.")] if newest == "the person's" else []),
    ]

    later = later_request("build the third one", chat).unplanned

    assert all(turn.content in later for turn in chat if turn.role == "user")
    assert long_list in later, "the newest list is the one the message can point at"
    assert "NEWER " in later or newest != "plain"
    assert newest == "plain" or memory.ASK_WHEN_MISSING in later
    assert len(later) < memory.LATER_CHARS + 1_500


def test_the_last_reply_gets_back_the_room_the_other_replies_leave() -> None:
    rows = "The rows:\n" + "\n".join(f"- row {i} " + "w" * 60 for i in range(56))
    chat = [
        *[Turn("assistant", f"R{i} {'t' * 1_400}\n\n{rows}") for i in (1, 2, 3)],
        Turn("user", "Big means 731 or more."),
        Turn("assistant", "LAST " + "t" * 1_400),
    ]

    assert chat[-1].content in later_request("go on", chat).unplanned


@pytest.mark.parametrize("words", [200, 500, 1_900])
@pytest.mark.parametrize("ending", ["the reply", "thanks", "a short exchange"])
@pytest.mark.parametrize("bullets", [False, True])
def test_the_reply_that_do_it_answers_stays_when_the_persons_words_fill_the_room(
    words: int, ending: str, bullets: bool
) -> None:
    orders = [t for i in range(60) for t in (Turn("user", f"Keep column {i}. " + "o" * words), Turn("assistant", "r" * 600))]  # fmt: skip
    parts = "\n\n- a: the price\n- b: the cost" if bullets else ""
    reply = Turn("assistant", f"{'w' * 550}{parts}\n\nFormula: [a] * 0.83 - 4.25")
    after = {"the reply": [], "thanks": [Turn("user", "Thanks.")]}.get(
        ending, [Turn("user", "Is it common?"), Turn("assistant", "Yes.")]
    )

    later = later_request("do it", [*orders, Turn("user", "How do I work out the fee?"), reply, *after]).unplanned

    assert reply.content in later and all(turn.content in later for turn in after)
    assert later.count("Keep column") >= 12 and "Keep column 59." in later
    assert len(later) < memory.LATER_CHARS + 1_500


def test_a_last_reply_too_long_for_its_share_is_cut_to_it_when_the_persons_words_fill_the_room() -> None:
    orders = [Turn("user", f"Keep column {i}. " + "o" * 300) for i in range(60)]
    items = "\n".join(f"- part {i} " + "w" * 60 for i in range(5))
    reply = Turn("assistant", f"{'w' * 1_000} HEAD\n\n{items}\n\n{'t' * 1_500}")

    later = later_request("do it", [*orders, reply]).unplanned

    assert " HEAD" in later and items in later and "t" * 1_000 not in later
    assert later.count("Keep column") >= 15 and len(later) < memory.LATER_CHARS + 1_500


def test_the_persons_words_alone_are_cut_from_the_oldest_and_the_newest_list_stays() -> None:
    orders = [Turn("user", f"Keep the filled rows of column {i}. " + "o" * 90) for i in range(80)]
    ideas = Turn("assistant", IDEAS)

    kept = later_request("build the third idea", [*orders, ideas, Turn("user", "Thanks.")]).unplanned

    assert IDEAS in kept and "column 79." in kept and "Thanks." in kept and "column 0." not in kept
    assert len(kept) < memory.LATER_CHARS + 1_500


def test_an_order_put_as_a_question_stays_when_the_questions_go() -> None:
    order = "Can you leave returns out of revenue and call it net_sales?"
    chat = [Turn("user", order), *[Turn("user", f"what is in column {i} " + "w" * 90 + "?") for i in range(100)]]

    later = later_request("add the revenue", chat).planned
    assert order in later and "what is in column 0 " not in later


def test_the_later_calls_are_told_to_ask_only_when_the_persons_words_are_cut() -> None:
    orders = [Turn("user", f"Keep the filled rows of column {i} and rename it. " + "w" * 60) for i in range(20)]

    fits, cut = (later_request("go on", chat).planned for chat in (orders, orders * 6))

    assert "rows of column 0 " in fits and memory.ASK_WHEN_MISSING not in fits
    assert "messages are left out.)" in cut and memory.ASK_WHEN_MISSING in cut
