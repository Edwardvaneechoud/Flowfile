import { describe, expect, it } from "vitest";
import {
  POPOUT_KINDS,
  POPOUT_ROUTES,
  POPOUT_SIZES,
  flowLabel,
  isFlowlessKind,
  isPopoutCommand,
  isPopoutFlowId,
  isPopoutHash,
  isPopoutKind,
  isPopoutMessage,
  parseFlowQuery,
  popoutWindowFeatures,
  popoutWindowHash,
  popoutWindowName,
  popoutWindowUrl,
  windowTitle,
} from "./popoutWindow";

describe("popoutWindow", () => {
  it("recognises every kind's route hash and nothing else", () => {
    for (const kind of POPOUT_KINDS) {
      expect(isPopoutHash(`#${POPOUT_ROUTES[kind]}`)).toBe(true);
      expect(isPopoutHash(`#${POPOUT_ROUTES[kind]}?flow=3`)).toBe(true);
    }
    expect(isPopoutHash("#/notebook?flow=3")).toBe(true);
    expect(isPopoutHash("#/popout/logs?flow=3")).toBe(true);
    expect(isPopoutHash("#/notebooks?flow=3")).toBe(false);
    expect(isPopoutHash("#/popout")).toBe(false);
    expect(isPopoutHash("#/popout/tables?flow=3")).toBe(false);
    expect(isPopoutHash("#/main/designer")).toBe(false);
    expect(isPopoutHash("")).toBe(false);
  });

  it("tells a kind from any other value", () => {
    expect(isPopoutKind("table")).toBe(true);
    expect(isPopoutKind("notebook")).toBe(true);
    expect(isPopoutKind("settings")).toBe(false);
    expect(isPopoutKind(3)).toBe(false);
    expect(isPopoutKind(undefined)).toBe(false);
  });

  it("builds the window name, route hash and url for a flow of each kind", () => {
    expect(popoutWindowName("notebook", 12)).toBe("flowfile-notebook-12");
    expect(popoutWindowName("logs", 12)).toBe("flowfile-logs-12");
    expect(popoutWindowHash("notebook", 12)).toBe("#/notebook?flow=12");
    expect(popoutWindowHash("table", 12, { node: 3 })).toBe("#/popout/table?flow=12&node=3");
    expect(
      popoutWindowUrl("#/notebook?flow=12", { origin: "http://localhost:8080", pathname: "/" }),
    ).toBe("http://localhost:8080/#/notebook?flow=12");
    expect(
      popoutWindowUrl("#/notebook?flow=12", {
        origin: "tauri://localhost",
        pathname: "/index.html",
      }),
    ).toBe("tauri://localhost/index.html#/notebook?flow=12");
  });

  it("reads a positive integer flow id from the query and -1 otherwise", () => {
    expect(parseFlowQuery("7")).toBe(7);
    expect(parseFlowQuery(["7", "8"])).toBe(7);
    expect(parseFlowQuery(7)).toBe(7);
    expect(parseFlowQuery("0")).toBe(-1);
    expect(parseFlowQuery("-3")).toBe(-1);
    expect(parseFlowQuery("7.5")).toBe(-1);
    expect(parseFlowQuery("abc")).toBe(-1);
    expect(parseFlowQuery(undefined)).toBe(-1);
    expect(parseFlowQuery(null)).toBe(-1);
  });

  it("titles the window after its kind and the flow", () => {
    expect(windowTitle("notebook", "orders")).toBe("Notebook – orders");
    expect(windowTitle("notebook", null)).toBe("Notebook");
    expect(windowTitle("notebook", "")).toBe("Notebook");
    expect(windowTitle("table", "orders")).toBe("Data – orders");
    expect(windowTitle("logs", undefined)).toBe("Logs");
    expect(windowTitle("ai", "orders")).toBe("AI Assistant – orders");
  });

  it("accepts a selection message and nothing else", () => {
    expect(isPopoutMessage({ type: "selection", previewNodeId: 3, previewToken: 2 })).toBe(true);
    expect(isPopoutMessage({ type: "selection", previewNodeId: null, previewToken: 0 })).toBe(true);
    expect(isPopoutMessage({ type: "preview", previewNodeId: 3, previewToken: 1 })).toBe(false);
    expect(isPopoutMessage({ type: "selection", previewNodeId: "3", previewToken: 1 })).toBe(false);
    expect(isPopoutMessage({ type: "selection", previewNodeId: 3, previewToken: "1" })).toBe(false);
    expect(isPopoutMessage({ type: "selection", previewNodeId: 3 })).toBe(false);
    expect(isPopoutMessage(null)).toBe(false);
  });

  it("keeps the assistant as one window for the app, with no flow in its route", () => {
    expect(isFlowlessKind("ai")).toBe(true);
    expect(isFlowlessKind("notebook")).toBe(false);
    expect(popoutWindowHash("ai", 0)).toBe("#/popout/ai");
    expect(popoutWindowHash("ai", 7)).toBe("#/popout/ai");
    expect(popoutWindowHash("ai", 0, { tab: "chat" })).toBe("#/popout/ai?tab=chat");
    expect(popoutWindowName("ai", 0)).toBe("flowfile-ai");
    expect(popoutWindowName("ai", 7)).toBe("flowfile-ai");
    expect(isPopoutHash(popoutWindowHash("ai", 0))).toBe(true);
  });

  it("takes 0 as the flowless kind's only id and a positive integer for every other kind", () => {
    expect(isPopoutFlowId("ai", 0)).toBe(true);
    expect(isPopoutFlowId("ai", 4)).toBe(false);
    expect(isPopoutFlowId("ai", -1)).toBe(false);
    expect(isPopoutFlowId("notebook", 4)).toBe(true);
    for (const id of [0, -1, 1.5, "4", null, undefined, Number.NaN]) {
      expect(isPopoutFlowId("notebook", id)).toBe(false);
    }
  });

  it("sizes the assistant as a narrow window and every other kind as before", () => {
    expect(POPOUT_SIZES.ai).toEqual({ width: 440, height: 760, minWidth: 360, minHeight: 480 });
    for (const kind of ["notebook", "table", "logs"] as const) {
      expect(POPOUT_SIZES[kind]).toEqual({
        width: 1100,
        height: 800,
        minWidth: 720,
        minHeight: 500,
      });
    }
    expect(popoutWindowFeatures(POPOUT_SIZES.ai)).toBe("popup=yes,width=440,height=760");
    expect(popoutWindowFeatures({ width: 500.4, height: 600.6 })).toBe(
      "popup=yes,width=500,height=601",
    );
  });

  it("accepts an assistant message with an object body and nothing else", () => {
    expect(isPopoutMessage({ type: "assistant", body: {} })).toBe(true);
    expect(isPopoutMessage({ type: "assistant", body: { a: [1] } })).toBe(true);
    expect(isPopoutMessage({ type: "assistant" })).toBe(false);
    expect(isPopoutMessage({ type: "assistant", body: [] })).toBe(false);
    expect(isPopoutMessage({ type: "assistant", body: "x" })).toBe(false);
    expect(isPopoutMessage({ type: "assistant", body: null })).toBe(false);
    expect(isPopoutMessage([{ type: "assistant", body: {} }])).toBe(false);
  });

  it("accepts a pop-out's command as a plain object with a string type", () => {
    expect(isPopoutCommand({ type: "open-flow", flowId: 3 })).toBe(true);
    expect(isPopoutCommand({ type: "x" })).toBe(true);
    expect(isPopoutCommand({ type: 3 })).toBe(false);
    expect(isPopoutCommand({})).toBe(false);
    expect(isPopoutCommand(null)).toBe(false);
    expect(isPopoutCommand("open-flow")).toBe(false);
    expect(isPopoutCommand([{ type: "x" }])).toBe(false);
    expect(
      isPopoutCommand(
        new (class {
          type = "x";
        })(),
      ),
    ).toBe(false);
  });

  it("labels the flow as the designer's tab bar does", () => {
    expect(flowLabel({ name: "orders.flowfile", display_name: "Orders" })).toBe("Orders");
    expect(flowLabel({ name: "orders", display_name: null })).toBe("orders");
    expect(flowLabel({ name: "Untitled flow 2026-10-08 04:19:57" })).toBe(
      "Untitled flow 2026-10-08 04:19:57",
    );
  });
});
