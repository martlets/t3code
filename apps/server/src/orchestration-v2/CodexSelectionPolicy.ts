import type { ModelSelection } from "@t3tools/contracts";
import * as Config from "effect/Config";

export const codexSolHighEnabled = Config.Boolean("T3CODE_CODEX_SOL_HIGH").pipe(
  Config.withDefault(false),
);

export function codexSolHighSelection(selection: ModelSelection): ModelSelection {
  return {
    ...selection,
    model: "gpt-6.2-sol",
    options: [
      ...(selection.options ?? []).filter((option) => option.id !== "reasoningEffort"),
      { id: "reasoningEffort", value: "high" },
    ],
  };
}
