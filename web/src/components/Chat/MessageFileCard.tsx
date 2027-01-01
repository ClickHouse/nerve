import { useId } from 'react';
import { fileKind, type FileKind } from '../../utils/fileKind';
import { formatSize } from '../../utils/formatSize';
import { Download } from '../ui/icons';
import { FileTile } from './FileTile';
import type { FileLink } from './view/messageViewEnv';

const KIND_NAMES: Record<FileKind, string> = {
  page: 'Page', image: 'Image', table: 'Table', text: 'Text', code: 'Code', data: 'Data', pdf: 'PDF', archive: 'Archive', file: 'File',
};

const CARD_CLASS = 'flex min-w-0 max-w-[min(20rem,100%)] items-center gap-2.5 rounded-lg border border-border bg-surface px-3 py-2 text-sm';

/**
 * The card of a file in a message: its tile, its name, and its kind with its
 * size when that is known. It downloads the file, or shows the note that
 * says why there is no file. Cards that stand below each other have one
 * width: with `fill`, and on a phone. Else a card is as wide as its text.
 */
export function MessageFileCard({ name, size, link, fill = false }: {
  name: string;
  size?: number | null;
  link: FileLink;
  fill?: boolean;
}) {
  const card = `${CARD_CLASS} ${fill ? 'w-full' : 'w-full sm:w-auto'}`;
  const detailId = useId();
  const kind = fileKind(name);
  const text = (detail: string, detailClass: string) => (
    <span className="min-w-0 flex-1">
      <span className="block truncate font-medium text-text" title={name}>{name}</span>
      <span id={detailId} className={`block text-xs text-text-muted ${detailClass}`}>{detail}</span>
    </span>
  );

  if ('note' in link) {
    return <span className={card}><FileTile kind={kind} />{text(link.note, 'break-words')}</span>;
  }
  return (
    <a
      href={link.href}
      download={name}
      aria-label={name}
      aria-describedby={detailId}
      className={`${card} transition-colors hover:bg-surface-hover`}
    >
      <FileTile kind={kind} />
      {text(size == null ? KIND_NAMES[kind] : `${KIND_NAMES[kind]}, ${formatSize(size)}`, 'truncate')}
      <Download size={14} className="shrink-0 text-text-muted" aria-hidden="true" />
    </a>
  );
}
