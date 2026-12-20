// A file dropped anywhere on the assistant's panel or window becomes a source of the chat.
import { onBeforeUnmount, ref } from "vue";
import { DRAG_WATCHDOG_MS, hasFiles } from "../../composables/useFileDropImport";

/** The drop outline and the handlers for the element holding the assistant; `addFiles` takes the files. */
export function useAssistantFileDrop(addFiles: (files: File[]) => Promise<void> | void) {
  const dropping = ref(false);
  // WKWebView can swallow the closing dragleave, so the outline clears itself.
  let dragWatchdog: ReturnType<typeof setTimeout> | null = null;

  const stopDropping = (): void => {
    dropping.value = false;
    if (dragWatchdog) clearTimeout(dragWatchdog);
    dragWatchdog = null;
  };
  onBeforeUnmount(stopDropping);

  const onDragOver = (event: DragEvent): void => {
    if (!hasFiles(event)) return;
    event.preventDefault();
    dropping.value = true;
    if (dragWatchdog) clearTimeout(dragWatchdog);
    dragWatchdog = setTimeout(stopDropping, DRAG_WATCHDOG_MS);
  };

  const onDragLeave = (event: DragEvent): void => {
    const holder = event.currentTarget as HTMLElement;
    if (!holder.contains(event.relatedTarget as Node | null)) stopDropping();
  };

  const onDrop = async (event: DragEvent): Promise<void> => {
    if (!hasFiles(event)) return;
    event.preventDefault();
    stopDropping();
    await addFiles(Array.from(event.dataTransfer?.files ?? []));
  };

  return { dropping, stopDropping, onDragOver, onDragLeave, onDrop };
}
