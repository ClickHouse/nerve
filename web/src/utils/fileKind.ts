/** What a card says a file is. `file` is a name that says nothing. */
export type FileKind = 'page' | 'image' | 'table' | 'text' | 'code' | 'data' | 'pdf' | 'archive' | 'file';

/** The extensions of each kind. */
const EXTENSIONS: [FileKind, string][] = [
  ['page', 'html htm'],
  ['image', 'png jpg jpeg gif webp avif svg bmp ico tif tiff heic'],
  ['table', 'csv tsv xlsx xls ods'],
  ['text', 'md mdx markdown txt log rst docx doc odt rtf'],
  ['code', 'py ipynb js jsx mjs cjs ts tsx css scss vue svelte sql sh bash zsh go rs c h cc cpp hpp cs java kt swift '
    + 'rb php pl lua r scala ex exs zig tf nix proto graphql diff patch'],
  ['data', 'json jsonl ndjson yaml yml toml xml ini cfg conf env lock parquet avro sqlite db'],
  ['pdf', 'pdf'],
  ['archive', 'zip tar gz tgz bz2 xz zst 7z rar'],
];

const KINDS = new Map(EXTENSIONS.flatMap(([kind, list]) => list.split(' ').map(extension => [extension, kind] as const)));

/** Names without an extension that say what the file is. */
const NAMES = new Map<string, FileKind>([
  ['readme', 'text'], ['license', 'text'], ['dockerfile', 'code'], ['makefile', 'code'],
]);

/** The kind of the file `name`, from its extension or its whole name. */
export function fileKind(name: string): FileKind {
  const lower = name.toLowerCase();
  const kind = lower.includes('.') ? KINDS.get(lower.split('.').pop() ?? '') : NAMES.get(lower);
  return kind ?? 'file';
}
