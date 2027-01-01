/** A size in bytes for a person, with one decimal below 10: `3.1 KB`, `212 KB`. */
export function formatSize(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`;
  const inMegabytes = bytes >= 1024 * 1024;
  const size = bytes / (inMegabytes ? 1024 * 1024 : 1024);
  return `${Number(size.toFixed(size < 10 ? 1 : 0))} ${inMegabytes ? 'MB' : 'KB'}`;
}
