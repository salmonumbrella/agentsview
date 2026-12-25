// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from "vite-plus/test";
import { mount, tick, unmount, type Component } from "svelte";
import { SessionsService } from "../../api/generated/index";
import { router } from "../../stores/router.svelte.js";
import SystemBoundaryCard from "../system/SystemBoundaryCard.svelte";
import ToolBlock from "./ToolBlock.svelte";

const peers = vi.spyOn(SessionsService, "getApiV1SessionsByIdMessagesByOrdinalPeers");
const mounted: Record<string, unknown>[] = [];

async function draw<P extends Record<string, unknown>>(component: Component<P>, props: P) {
  const target = document.body.appendChild(document.createElement("div"));
  mounted.push(mount(component, { target, props }));
  await tick();
  await new Promise((resolve) => setTimeout(resolve));
  return [...target.querySelectorAll<HTMLAnchorElement>("a")];
}

const shellCall = (command: string) => ({
  tool_name: "Bash",
  category: "Bash",
  call_index: 1,
  input_json: JSON.stringify({ command }),
});

const card = (content: string) => ({
  subtype: "peer_message",
  content,
  timestamp: "",
  ordinal: 0,
  sessionId: "worker",
});

afterEach(() => {
  mounted.splice(0).forEach((component) => void unmount(component));
  document.body.innerHTML = "";
  peers.mockReset();
});

describe("peer session links", () => {
  it("links a send to each receiving session", async () => {
    peers.mockResolvedValue([
      { session_id: "codex:0198c0de-0000-7000-8000-000000004769", agent: "codex", ordinal: 3 },
      { session_id: "other", agent: "claude", ordinal: 0 },
    ]);
    const links = await draw(ToolBlock, {
      sessionId: "lead",
      ordinal: 2,
      content: "",
      toolCall: shellCall('hc send t7 "go"'),
    });

    expect(peers.mock.calls[0]!.slice(0, 2)).toEqual([
      { id: "lead", ordinal: 2 },
      { call_index: 1 },
    ]);
    expect(links.map((link) => link.textContent!.replace(/\s+/g, " ").trim())).toEqual([
      "Open receiving session Codex 0198c0de-000",
      "Open receiving session Claude other",
    ]);
    expect(links[0]!.getAttribute("href")).toBe(
      "/sessions/codex/0198c0de-0000-7000-8000-000000004769?msg=3",
    );
  });

  it("opens the sender of a received message at the call", async () => {
    peers.mockResolvedValue([{ session_id: "lead", agent: "claude", ordinal: 2 }]);
    const navigate = vi.spyOn(router, "navigateToSession");
    const [link] = await draw(SystemBoundaryCard, card('<hc from="t3 lead">go</hc>'));

    expect(peers.mock.calls[0]!.slice(0, 2)).toEqual([{ id: "worker", ordinal: 0 }, {}]);
    expect(link!.textContent).toContain("Open sending session");
    expect(link!.getAttribute("href")).toBe("/sessions/lead?msg=2");
    link!.click();
    expect(navigate).toHaveBeenCalledWith("lead", { msg: "2" });
    navigate.mockRestore();
  });

  it("draws nothing without a match or when the request fails", async () => {
    peers.mockResolvedValueOnce([]).mockRejectedValueOnce(new Error("offline"));
    expect(await draw(SystemBoundaryCard, card('<hc from="t3">one</hc>'))).toEqual([]);
    expect(await draw(SystemBoundaryCard, card('<hc from="t3">two</hc>'))).toEqual([]);
    expect(peers).toHaveBeenCalledTimes(2);
  });

  it("asks only for rows that could link", async () => {
    await draw(ToolBlock, {
      sessionId: "lead",
      ordinal: 0,
      content: "",
      toolCall: shellCall("ls"),
    });
    await draw(SystemBoundaryCard, card("<cross-session-message>go</cross-session-message>"));
    expect(peers).not.toHaveBeenCalled();
  });
});
