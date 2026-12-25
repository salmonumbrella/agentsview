<script lang="ts">
  import { Disclosure, overlayScrollbars } from "@kenn-io/kit-ui";
  import { m } from "../../i18n/index.js";
  import { ui } from "../../stores/ui.svelte.js";
  import { formatTimestamp, truncate } from "../../utils/format.js";
  import { blockKey } from "../../search/block-text.js";
  import { searchBlock } from "../../search/session-block.svelte.js";
  import { searchCollapsed } from "../../search/component-state.js";
  import { inSessionSearch } from "../../stores/inSessionSearch.svelte.js";

  interface Props {
    subtype: string;
    content: string;
    timestamp: string;
    ordinal?: number;
  }
  let { subtype, content, timestamp, ordinal }: Props = $props();

  // A Claude Code or herdr wrapper around another session's message. The body
  // ends at the last closing tag, because it may quote one itself.
  const PEER_WRAPPER = /^<(cross-session-message|hc)((?:\s+[\w-]+="[^"\n]*")*)>([\s\S]*)<\/\1>/m;
  let searchKey = $derived(subtype === "peer_message" && ordinal !== undefined ? blockKey(ordinal, "system", 0) : undefined);
  let userCollapsed = $state(true);
  let overrideSeq = $state(-1);
  let collapsed = $derived(searchCollapsed(
    userCollapsed, inSessionSearch.isCurrentBlock(searchKey),
    inSessionSearch.navigationRevision, overrideSeq,
  ));

  const LABELS: Record<string, string> = $derived({
    continuation: m.system_boundary_continuation(),
    resume: m.system_boundary_resume(),
    interrupted: m.system_boundary_interrupted(),
    task_notification: m.system_boundary_task_notification(),
    stop_hook: m.system_boundary_stop_hook(),
    peer_message: m.system_boundary_peer_message(),
    stop_hook_summary: m.system_boundary_stop_hook_summary(),
    hook_cancelled: m.system_boundary_hook_cancelled(),
    hook_success: m.system_boundary_hook_success(),
    hook_additional_context: m.system_boundary_hook_success(),
  });

  let label = $derived(LABELS[subtype] ?? subtype);
  let preview = $derived(firstLine(content ?? ""));
  let peer = $derived.by(() => {
    if (subtype !== "peer_message") return undefined;
    const [, tag, attrs = "", body = content] = PEER_WRAPPER.exec(content) ?? [];
    // Claude Code's from is an address; its sender's name is in from-name.
    const name = tag === "hc" ? / from="([^"]*)"/ : / from-name="([^"]*)"/;
    return { sender: name.exec(attrs)?.[1], line: firstLine(body) };
  });

  function firstLine(text: string): string {
    return truncate(text.trim().split("\n")[0] ?? "", 140);
  }
</script>

<div
  class="system-boundary"
  title={m.system_boundary_title({ subtype })}
>
  <span class="label">{label}</span>
  {#if peer?.sender}
    <span class="sender">{peer.sender}</span>
  {/if}
  {#if timestamp}
    <span class="timestamp">
      &middot; {formatTimestamp(timestamp, ui.alwaysShowYear)}
    </span>
  {/if}
  {#if peer?.line}
    <span class="preview">{peer.line}</span>
  {/if}
  {#if preview}
    <Disclosure variant="plain" open={!collapsed} summaryAttributes={{ onclick: (event) => {
      event.preventDefault();
      userCollapsed = !collapsed;
      overrideSeq = inSessionSearch.navigationRevision;
    } }}>
      {#snippet summary()}
        <span class="show-content">{m.system_boundary_show_content()}</span>
      {/snippet}
      <pre {@attach searchBlock(searchKey)} {@attach overlayScrollbars({ axis: "x" })}>{content}</pre>
    </Disclosure>
  {/if}
</div>

<style>
  .system-boundary {
    padding: 6px 12px;
    margin: 4px 12px;
    background: color-mix(
      in srgb, var(--text-muted) 6%, transparent
    );
    border-left: 3px solid
      color-mix(in srgb, var(--text-muted) 40%, transparent);
    border-radius: 0 var(--radius-sm, 4px)
      var(--radius-sm, 4px) 0;
    font-size: 12px;
    color: var(--text-secondary);
    display: flex;
    flex-direction: column;
    gap: 4px;
  }
  .label {
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.04em;
    font-size: 11px;
  }
  .sender {
    font-weight: 600;
    font-size: 11px;
  }
  .preview {
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }
  .timestamp,
  .show-content {
    font-size: 11px;
    font-weight: 400;
    color: var(--text-muted);
  }
  pre {
    white-space: pre-wrap;
    margin: 6px 0 0;
    padding: 8px 10px;
    font-size: 12px;
    background: var(--bg-inset);
    border-radius: var(--radius-sm, 4px);
    overflow-x: auto;
  }
</style>
