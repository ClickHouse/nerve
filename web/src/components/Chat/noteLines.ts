/**
 * A note of Nerve in the text of a message: `[nerve:KEY kind facts]`, alone
 * on its line (docs/notes.md). The words of a note start with its kind,
 * which is a word.
 *
 * Only the form counts here. In a message that Nerve or a channel built, the
 * words of other people have a backslash in everything that opens like a
 * note, so no line of theirs has this form. A message that a person typed in
 * the web chat is stored as typed: a line of this form in it shows the same
 * way, and the model gets it defused.
 */
const NOTE_LINE = /^\[nerve:[0-9a-f]{8} ([A-Za-z][A-Za-z0-9 @:,.\-_()]{0,159})\]$/;

export type MessagePart =
  | { type: 'text'; text: string }
  /** `line` is the note as it is stored, with its key. */
  | { type: 'note'; kind: string; facts: string; line: string };

/**
 * The text of a message as its note lines and the text between them, in
 * order. A text without a note line is one part, unchanged. Beside a note
 * line the empty lines go: they only parted the note from the text.
 */
export function messageParts(text: string): MessagePart[] {
  const parts: MessagePart[] = [];
  let plain: string[] = [];
  let noted = false;
  const flush = () => {
    while (plain.length > 0 && !plain[0].trim()) plain.shift();
    while (plain.length > 0 && !plain[plain.length - 1].trim()) plain.pop();
    if (plain.length > 0) parts.push({ type: 'text', text: plain.join('\n') });
    plain = [];
  };
  for (const line of text.split('\n')) {
    const words = NOTE_LINE.exec(line)?.[1];
    if (words === undefined) {
      plain.push(line);
      continue;
    }
    noted = true;
    flush();
    const [kind, ...facts] = words.split(' ');
    parts.push({ type: 'note', kind, facts: facts.join(' '), line });
  }
  if (!noted) return text ? [{ type: 'text', text }] : [];
  flush();
  return parts;
}
