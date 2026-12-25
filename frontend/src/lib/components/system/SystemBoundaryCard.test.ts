// @vitest-environment jsdom
import { afterEach, describe, expect, it } from "vite-plus/test";
import { mount, unmount } from "svelte";
// @ts-ignore
import SystemBoundaryCard from "./SystemBoundaryCard.svelte";

afterEach(() => {
  document.body.innerHTML = "";
});

function mountPeer(content: string) {
  return mount(SystemBoundaryCard, {
    target: document.body,
    props: { subtype: "peer_message", content, timestamp: "2026-04-18T12:00:00Z" },
  });
}

const sender = () => document.body.querySelector(".sender")?.textContent;
const preview = () => document.body.querySelector(".preview")?.textContent;

describe("SystemBoundaryCard", () => {
  it("renders a human label for a known subtype", () => {
    const c = mount(SystemBoundaryCard, {
      target: document.body,
      props: {
        subtype: "continuation",
        content: "This session is being continued from...",
        timestamp: "2026-04-18T12:00:00Z",
      },
    });
    expect(document.body.textContent).toMatch(/Session continuation/);
    unmount(c);
  });

  it("shows the label and the sender's name on the closed card", () => {
    const c = mountPeer(
      '<cross-session-message from="uds:/tmp/peer.sock" from-name="Kite-Review" from-mode="prompting">\nPING\n</cross-session-message>',
    );
    expect(document.body.querySelector(".label")?.textContent).toBe("Message from another session");
    expect(sender()).toBe("Kite-Review");
    // The label is uppercased by its class, so the name stays outside it.
    expect(document.body.querySelector(".label .sender")).toBeNull();
    // The name and time share one line.
    expect(document.body.querySelector(".byline")?.textContent?.trim()).toMatch(
      /^Kite-Review\s*\u00b7/,
    );
    unmount(c);
  });

  it.each([
    [
      "a wrapper between Claude Code's preamble and notice",
      'Another Claude session sent a message:\n<cross-session-message from="uds:/tmp/peer.sock" from-name="peer-a">\n\nThe retry logic is ready.\nSecond line.\n</cross-session-message>\n\nThis came from another Claude session.',
      "peer-a",
      "The retry logic is ready.",
    ],
    [
      "a herdr tag",
      '<hc from="t7 review" reach="hc send t7 when done or stuck">Check the </hc> tag.</hc>',
      "t7 review",
      "Check the </hc> tag.",
    ],
    [
      "a CodeBuddy teammate message",
      '<teammate-message teammate_id="team-lead" summary="Build scripts">\nList the build scripts\n</teammate-message>',
      "team-lead",
      "List the build scripts",
    ],
    [
      "an Antigravity message quoting a wrapper",
      '[Message] timestamp=2026-12-02T20:40:34Z sender=agent priority=MESSAGE_PRIORITY_HIGH content=Reply like this:\n<cross-session-message from-name="someone-else">\nok\n</cross-session-message>',
      undefined,
      "Reply like this:",
    ],
    [
      "a wrapper naming no sender",
      '<cross-session-message from="uds:/tmp/peer.sock">Please review.</cross-session-message>',
      undefined,
      "Please review.",
    ],
    [
      "text with no wrapper",
      "\n\nExplain <cross-session-message> here.\nMore.",
      undefined,
      "Explain <cross-session-message> here.",
    ],
    ["a long line", "a".repeat(200), undefined, `${"a".repeat(139)}\u2026`],
  ])("reads the sender and first line from %s", (_, content, from, line) => {
    const c = mountPeer(content);
    expect(sender()).toBe(from);
    expect(preview()).toBe(line);
    expect(document.body.querySelector("pre")?.textContent).toBe(content);
    unmount(c);
  });

  it("falls back to the raw subtype when unknown", () => {
    const c = mount(SystemBoundaryCard, {
      target: document.body,
      props: {
        subtype: "future_unknown_subtype",
        content: "anything",
        timestamp: "2026-04-18T12:00:00Z",
      },
    });
    expect(document.body.textContent).toMatch(/future_unknown_subtype/);
    unmount(c);
  });

  it("shows the content preview as collapsed details", () => {
    const c = mount(SystemBoundaryCard, {
      target: document.body,
      props: {
        subtype: "stop_hook",
        content: "line one\nline two\nline three",
        timestamp: "2026-04-18T12:00:00Z",
      },
    });
    // <details> contains the full content; hidden until expanded.
    const details = document.body.querySelector("details");
    expect(details).toBeTruthy();
    expect(details?.querySelector("pre")?.textContent).toBe("line one\nline two\nline three");
    // Only peer messages show a line on the closed card.
    expect(preview()).toBeUndefined();
    unmount(c);
  });
});
