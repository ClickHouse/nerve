import type { FileKind } from '../../utils/fileKind';
import {
  AppWindow, Archive, Braces, CodeXml, File, FileText, Image, PackageCheck, Table, type Icon,
} from '../ui/icons';

/** A kind of file, or a published artifact. */
type TileKind = FileKind | 'artifact';

const LOOK: Record<TileKind, { icon: Icon; color: string; tile: string }> = {
  page: { icon: AppWindow, color: 'text-hue-sky', tile: 'bg-hue-sky/12' },
  image: { icon: Image, color: 'text-hue-violet', tile: 'bg-hue-violet/12' },
  table: { icon: Table, color: 'text-hue-emerald', tile: 'bg-hue-emerald/12' },
  text: { icon: FileText, color: 'text-text-muted', tile: 'bg-text-muted/12' },
  code: { icon: CodeXml, color: 'text-hue-cyan', tile: 'bg-hue-cyan/12' },
  data: { icon: Braces, color: 'text-hue-amber', tile: 'bg-hue-amber/12' },
  pdf: { icon: FileText, color: 'text-hue-red', tile: 'bg-hue-red/12' },
  archive: { icon: Archive, color: 'text-text-muted', tile: 'bg-text-muted/12' },
  artifact: { icon: PackageCheck, color: 'text-hue-orange', tile: 'bg-hue-orange/12' },
  file: { icon: File, color: 'text-text-muted', tile: 'bg-text-muted/12' },
};

/** The icon of a kind of file, in its color, for a dense row. */
export function FileKindIcon({ kind, size }: { kind: TileKind; size: number }) {
  const { icon: KindIcon, color } = LOOK[kind];
  return <KindIcon size={size} className={`shrink-0 ${color}`} aria-hidden="true" />;
}

/** The tile at the left of a file card. The card says the kind in its text. */
export function FileTile({ kind }: { kind: TileKind }) {
  return (
    <span className={`flex h-8 w-8 shrink-0 items-center justify-center rounded-lg ${LOOK[kind].tile}`}>
      <FileKindIcon kind={kind} size={16} />
    </span>
  );
}
