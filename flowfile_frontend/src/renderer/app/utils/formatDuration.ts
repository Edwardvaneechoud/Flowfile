/**
 * A duration in seconds as Run History shows it: "12ms", "4.2s", "1m 5s".
 * `spaced` gives the designer's form: "12 ms", "4.2 s", "7 s", "1 min 5 s".
 */
export function formatDuration(seconds: number | null, spaced = false): string {
  if (seconds === null) return "--";
  if (!spaced) {
    if (seconds < 1) return `${Math.round(seconds * 1000)}ms`;
    if (seconds < 60) return `${seconds.toFixed(1)}s`;
    return `${Math.floor(seconds / 60)}m ${Math.round(seconds % 60)}s`;
  }
  if (seconds < 1) return `${Math.round(seconds * 1000)} ms`;
  if (seconds < 60) return `${seconds.toFixed(1).replace(/\.0$/, "")} s`;
  const total = Math.round(seconds);
  const minutes = Math.floor(total / 60);
  const rest = total % 60;
  return rest ? `${minutes} min ${rest} s` : `${minutes} min`;
}
