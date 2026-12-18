/**
 * A pop-out window's side of the designer's message channel: listen first, then report ready, since
 * a message sent before the listener exists is lost on both platforms; the designer answers with the
 * state the window should show. Reported again when the flow id changes (a Save As), and in web
 * mode when the designer page reloaded and announces itself, so it can take this window back.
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
