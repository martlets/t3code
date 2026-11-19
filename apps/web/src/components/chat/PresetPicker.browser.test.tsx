import { ModelPickerPresentation } from "@t3tools/contracts";
import * as Schema from "effect/Schema";
import payload from "../../../../server/src/provider/modelPickerPresentation.json";
const presentation = Schema.decodeSync(ModelPickerPresentation)(payload);
import { expect, it, vi } from "vite-plus/test";
import { ProviderInstanceId, type ModelSelection } from "@t3tools/contracts";
import type { ProviderInstanceEntry } from "../../providerInstances";
import { PresetPicker } from "./PresetPicker";
import catalog from "./fixtures/localPickerCatalog.json";

const entries = catalog.map((p) => ({
  ...p,
  driverKind: p.instanceId === "claudeAgent" ? "claudeAgent" : "codex",
  status: "ready",
  isAvailable: true,
  installed: true,
  isDefault: false,
  models: p.models.map((m) => ({ ...m, name: m.slug, isCustom: false })),
})) as unknown as ProviderInstanceEntry[];
const current: ModelSelection = {
  instanceId: ProviderInstanceId.make("codexHigh"),
  model: "gpt-6.2-astra",
  options: [
    { id: "reasoningEffort", value: "high" },
    { id: "serviceTier", value: "priority" },
  ],
};
import { render } from "../../../test/render";

it.each([true, false])(
  "dispatches the server preset while preserving legacy identity=%s",
  async (preserveLegacy) => {
    const dispatch = vi.fn();
    // This list has no route-dependent behavior.
    await using screen = await render(
      <PresetPicker
        presentation={presentation}
        entries={entries}
        current={current}
        preserveLegacy={preserveLegacy}
        onSelect={dispatch}
      />,
      { router: false },
    );
    await expect
      .element(screen.getByRole("button", { name: "claude-fable-5-2 · high · Fast", exact: true }))
      .toBeDisabled();
    await screen
      .getByRole("button", { name: "gpt-6.1-sol · high · Standard", exact: true })
      .click();
    expect(dispatch).toHaveBeenCalledWith({
      instanceId: preserveLegacy ? "codexHigh" : "codex",
      model: "gpt-6.1-sol",
      options: [
        { id: "reasoningEffort", value: "high" },
        { id: "serviceTier", value: "default" },
      ],
    });
  },
);
