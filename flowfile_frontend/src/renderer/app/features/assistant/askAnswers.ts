// Which of My answers show: every one, or only those marked right or not right, and a question with
// no answer only once when it was asked again.
import type { TaskSummary } from "../../api/assistant.api";

export type AnswersFilter = "all" | "right" | "not_right";

export interface VerdictCounts {
  right: number;
  not_right: number;
}

type Judged = Pick<TaskSummary, "verdict">;

/** How many answers carry each verdict. */
export function verdictCounts(rows: Judged[]): VerdictCounts {
  const counts: VerdictCounts = { right: 0, not_right: 0 };
  for (const row of rows) {
    if (row.verdict?.verdict === "right") counts.right += 1;
    else if (row.verdict?.verdict === "not_right") counts.not_right += 1;
  }
  return counts;
}

/** The filter in force: the one chosen while it still has answers, else All. */
export const filterInForce = (chosen: AnswersFilter, counts: VerdictCounts): AnswersFilter =>
  chosen !== "all" && counts[chosen] > 0 ? chosen : "all";

/** The answers a filter shows, in the order they came. */
export const answersShown = <T extends Judged>(rows: T[], filter: AnswersFilter): T[] =>
  filter === "all" ? rows : rows.filter((row) => row.verdict?.verdict === filter);

type Listed = Pick<TaskSummary, "kind" | "status" | "outcome" | "question" | "verdict">;

/**
 * The answers newest first, leaving out a question that got no answer and no verdict once the same
 * question was asked again later, as each table picked on a card asks it again.
 */
export function withoutAskedAgain<T extends Listed>(rows: T[]): T[] {
  const askedLater = new Set<string>();
  return rows.filter((row) => {
    const question = row.kind === "ask" ? row.question?.trim().toLowerCase() : undefined;
    if (!question) return true;
    const ended = row.status === "done" || row.status === "failed";
    const superseded =
      askedLater.has(question) && ended && row.outcome !== "answer" && !row.verdict;
    askedLater.add(question);
    return !superseded;
  });
}
