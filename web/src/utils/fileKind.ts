/** What a card says a file is. `file` is a name that says nothing. */
export type FileKind = 'page' | 'image' | 'table' | 'text' | 'code' | 'data' | 'pdf' | 'archive' | 'file';

/** The extensions of each kind. A name without a dot counts as its own extension (`Dockerfile`). */
const EXTENSIONS: [FileKind, string][] = [
  ['page', 'html htm'],
  ['image', 'png jpg jpeg gif webp avif svg bmp ico tif tiff heic'],
  ['table', 'csv tsv xlsx xls ods'],
  ['text', 'md mdx markdown txt log rst docx doc odt rtf readme license'],
  ['code', 'py ipynb js jsx mjs cjs ts tsx css scss vue svelte sql sh bash zsh go rs c h cc cpp hpp cs java kt swift '
    + 'rb php pl lua r scala ex exs zig tf nix proto graphql diff patch dockerfile makefile'],
  ['data', 'json jsonl ndjson yaml yml toml xml ini cfg conf env lock parquet avro sqlite db'],
  ['pdf', 'pdf'],
  ['archive', 'zip tar gz tgz bz2 xz zst 7z rar'],
];

const KINDS = new Map(EXTENSIONS.flatMap(([kind, list]) => list.split(' ').map(extension => [extension, kind] as const)));

/** The kind of the file `name`, from its extension. */
export function fileKind(name: string): FileKind {
  return KINDS.get(name.toLowerCase().split('.').pop() ?? '') ?? 'file';
}
