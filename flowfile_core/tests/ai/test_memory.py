"""What an AI request remembers of the chat before it: the whole conversation, cut to a size and never to a count."""

from __future__ import annotations

import pytest

from flowfile_core.ai import memory
from flowfile_core.ai.memory import (
    ChatTurn,
    Turn,
    agent_prompt,
    earlier_turns,
    follow_up_prompt,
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

    assert other.startswith('This was in another flow, "Old sales"; its files and steps are not in this one.')
    assert "it is in that flow" in other and "in the flow." not in other
    assert "took it back; it is not in the flow" in undone and "it is in the flow" not in undone
    assert undone_by_line == undone
    assert 'another flow, "Old sales"' in answer and answer.endswith("It has 3 steps.")
    prompt = agent_prompt("customers per country", [elsewhere, accepted_there])
    assert "use only the files and steps the latest message names" in prompt
    assert "say that you cannot see it any more and ask" in prompt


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

    assert turns[0].content.startswith("The person accepted this change; it is in the flow. What it did: Added 1 step")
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
