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

  it("labels a message from another session", () => {
    const c = mount(SystemBoundaryCard, {
      target: document.body,
      props: {
        subtype: "peer_message",
        content: '<cross-session-message from-name="peer">\nhello\n</cross-session-message>',
        timestamp: "2026-04-18T12:00:00Z",
      },
    });
    expect(document.body.textContent).toMatch(/Message from another session/);
    unmount(c);
  });

  it("shows the sender's name from the wrapper on the closed card", () => {
    const c = mountPeer(
      '<cross-session-message from="uds:/tmp/peer.sock" from-name="Kite-Review" from-mode="prompting">\nPING\n</cross-session-message>',
    );
    expect(sender()).toBe("Kite-Review");
    // The label is uppercased by its class, so the name stays outside it.
    expect(document.body.querySelector(".label .sender")).toBeNull();
    // The name and time share one line.
    expect(document.body.querySelector(".byline")?.textContent?.trim()).toMatch(
      /^Kite-Review\s*\u00b7/,
    );
    unmount(c);
  });

  it("shows the first non-empty line of the message without its wrapper", () => {
    const content =
      'Another Claude session sent a message:\n<cross-session-message from="uds:/tmp/peer.sock" from-name="peer-a">\n\nThe retry logic is ready.\nSecond line.\n</cross-session-message>\n\nThis came from another Claude session.';
    const c = mountPeer(content);
    expect(preview()).toBe("The retry logic is ready.");
    expect(document.body.querySelector("pre")?.textContent).toBe(content);
    unmount(c);
  });

  it("reads the sender and line from a herdr tag", () => {
    const c = mountPeer(
      '<hc from="t7 review" reach="hc send t7 when done or stuck">Check the </hc> tag.</hc>',
    );
    expect(sender()).toBe("t7 review");
    expect(preview()).toBe("Check the </hc> tag.");
    unmount(c);
  });

  it("reads the sender and line from a CodeBuddy teammate message", () => {
    const c = mountPeer(
      '<teammate-message teammate_id="team-lead" summary="Build scripts">\nList the build scripts\n</teammate-message>',
    );
    expect(sender()).toBe("team-lead");
    expect(preview()).toBe("List the build scripts");
    unmount(c);
  });

  it("drops the Antigravity header and takes no sender from a quoted wrapper", () => {
    const c = mountPeer(
      '[Message] timestamp=2026-12-02T20:40:34Z sender=agent priority=MESSAGE_PRIORITY_HIGH content=Reply like this:\n<cross-session-message from-name="someone-else">\nok\n</cross-session-message>',
    );
    expect(sender()).toBeUndefined();
    expect(preview()).toBe("Reply like this:");
    unmount(c);
  });

  it("shows no sender when the wrapper names none", () => {
    const c = mountPeer(
      '<cross-session-message from="uds:/tmp/peer.sock">Please review.</cross-session-message>',
    );
    expect(sender()).toBeUndefined();
    expect(preview()).toBe("Please review.");
    unmount(c);
  });

  it("shows the first non-empty line when there is no wrapper", () => {
    const c = mountPeer("\n\nExplain <cross-session-message> here.\nMore.");
    expect(sender()).toBeUndefined();
    expect(preview()).toBe("Explain <cross-session-message> here.");
    unmount(c);
  });

  it("cuts a long message line", () => {
    const c = mountPeer("a".repeat(200));
    expect(preview()).toBe(`${"a".repeat(139)}\u2026`);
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
