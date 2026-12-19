/**
 * A pop-out's side of the designer channel: listen first, then report ready, since earlier messages
 * are lost. Reports again on a flow id change and, on the web, when a reloaded designer announces.
 */
import { onMounted, onUnmounted, watch, type Ref } from "vue";
import { desktop } from "../../../lib/desktop";
import { isPopoutFlowId, type PopoutKind, type PopoutMessage } from "../../../lib/popoutWindow";

export function usePopoutChannel(options: {
  kind: PopoutKind;
  flowId: Ref<number>;
  onMessage: (message: PopoutMessage) => void;
}): void {
  let unlisten: (() => void) | null = null;
  let unlistenMain: (() => void) | null = null;
  let unmounted = false;

  const report = (flowId: number) => {
    if (!isPopoutFlowId(options.kind, flowId)) return;
    void desktop
      .reportPopoutReady(options.kind, flowId)
      .catch((error) => console.warn("[popout] ready not reported to the designer:", error));
  };

  onMounted(async () => {
    const off = await desktop.onPopoutMessage(options.onMessage);
    if (unmounted) {
      off();
      return;
    }
    unlisten = off;
    report(options.flowId.value);
    const offMain = await desktop.onMainWindowAnnounced(() => report(options.flowId.value));
    if (unmounted) offMain();
    else unlistenMain = offMain;
  });

  watch(options.flowId, (flowId) => {
    if (unlisten) report(flowId);
  });

  onUnmounted(() => {
    unmounted = true;
    unlisten?.();
    unlisten = null;
    unlistenMain?.();
    unlistenMain = null;
  });
}
