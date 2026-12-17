import { describe, expect, it } from "vitest";
import { NodeNameTakenError, SaveConflictError, saveConflictOf } from "./nodeDesigner";

describe("saveConflictOf", () => {
  it("reads a taken name or file as a name conflict, with core's sentence", () => {
    for (const code of ["NODE_FILE_EXISTS", "NODE_KEY_TAKEN", "BUILTIN_NODE_KEY_COLLISION"]) {
      const err = saveConflictOf({ error_code: code, error: "Choose another name." });
      expect(err).toBeInstanceOf(NodeNameTakenError);
      expect((err as NodeNameTakenError).code).toBe(code);
      expect(err.message).toBe("Choose another name.");
    }
  });

  it("reads a changed file, and a 409 from an older core, as a file changed on disk", () => {
    expect(saveConflictOf({ error_code: "FILE_CHANGED", error: "x" })).toBeInstanceOf(
      SaveConflictError,
    );
    expect(saveConflictOf({ error: "The node file changed on disk." })).toBeInstanceOf(
      SaveConflictError,
    );
    expect(saveConflictOf(undefined)).toBeInstanceOf(SaveConflictError);
  });
});
