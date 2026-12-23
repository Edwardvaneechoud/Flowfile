// What became of the change a run staged, and the line its card says about it.
import { plural } from "../../utils/text";

export type ChangeOutcome = "accepted" | "rejected" | "undone" | "replaced" | "gone";

/** "3 changes ready for review" while they wait, else what became of them. */
export function stagedLine(count: number, outcome: ChangeOutcome | null): string {
  const changes = plural(count, "change");
  switch (outcome) {
    case "replaced":
      return "Replaced by a newer proposal";
    case "accepted":
      return `${changes} accepted`;
    case "rejected":
      return `${changes} rejected`;
    case "undone":
      return `${changes} undone`;
    case "gone":
      return `${changes}, no longer waiting for review`;
    default:
      return `${changes} ready for review`;
  }
}
