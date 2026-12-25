<!-- ABOUTME: Links a shell call or a received message to the other session of
     ABOUTME: a message one agent sent another with herdr's hc send. -->
<script lang="ts">
  import { SessionsService, type PeerlinkLink } from "../../api/generated/index";
  import { router } from "../../stores/router.svelte.js";
  import { agentLabel } from "../../utils/agents.js";
  import { sessionDisplayId } from "../../utils/sessionDisplayId.js";
  import { ExternalLinkIcon } from "../../icons.js";
  import { m } from "../../i18n/index.js";

  interface Props {
    sessionId: string;
    ordinal: number;
    /** The hc send call to find receivers for; undefined finds the sender of a received message. */
    callIndex?: number;
    /** The transcript data shown; when it changes, the links are looked up again. */
    row: unknown;
  }

  let { sessionId, ordinal, callIndex, row }: Props = $props();
  let links = $state<PeerlinkLink[]>([]);

  $effect(() => {
    void row;
    const controller = new AbortController();
    const show = (found: PeerlinkLink[]) => {
      if (!controller.signal.aborted) links = found;
    };
    SessionsService.getApiV1SessionsByIdMessagesByOrdinalPeers(
      { id: sessionId, ordinal },
      callIndex === undefined ? {} : { call_index: callIndex },
      { signal: controller.signal },
    ).then(show, () => show([]));
    return () => controller.abort();
  });

  function open(event: MouseEvent, link: PeerlinkLink) {
    event.stopPropagation();
    if (event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
    event.preventDefault();
    router.navigateToSession(link.session_id, { msg: String(link.ordinal) });
  }
</script>

{#each links as link (`${link.session_id} ${link.ordinal}`)}
  <a
    class="peer-link"
    class:under-call={callIndex !== undefined}
    href={router.buildSessionHref(link.session_id, { msg: String(link.ordinal) })}
    onclick={(event) => open(event, link)}
  >
    <span>{callIndex === undefined ? m.peer_links_open_sending() : m.peer_links_open_receiving()}</span>
    <span>{agentLabel(link.agent)}</span>
    <span class="peer-id">{sessionDisplayId(link.session_id).slice(0, 12)}</span>
    <ExternalLinkIcon size="10" strokeWidth="2.2" aria-hidden="true" />
  </a>
{/each}

<style>
  .peer-link {
    display: flex;
    align-self: flex-start;
    align-items: center;
    gap: 4px;
    font-size: 10px;
    color: var(--text-secondary);
    text-decoration: none;
    transition: color 0.1s, background 0.1s;
  }
  .peer-link.under-call {
    padding: 7px 10px;
    border-top: 1px solid var(--border-muted);
  }
  .peer-link:hover {
    color: var(--accent-green);
    background: var(--bg-surface-hover);
  }
  .peer-id { font-family: var(--font-mono); }
</style>
