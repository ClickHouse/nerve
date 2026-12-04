# Generated image delivery

An inline Codex `imageGeneration` result appears as an image/download card in
the web conversation if workspace downloads are allowed for the file. When
the originating turn posts its answer to an attachment-capable channel,
Nerve also attempts to send the image there.
Telegram receives a document in the originating chat or forum topic. Turns
configured to reply through an explicit answer tool keep the card in the
session unless the agent explicitly shares the file.

Only bounded inline PNG, JPEG and WebP data is imported. Image inspection
outputs and subagent work never trigger automatic delivery. Native file
paths and file IDs are left to the explicit file flow. Codex receives a
backend instruction to let Nerve handle inline images. For a result without
inline bytes, it can share a verified workspace file through the explicit
file flow when the user still needs an attachment. This fallback uses the
originating hosted connection or the original Telegram topic when known.

The validated image is saved under `<workspace>/output/generated-images/`
using session and content hashes. The attachment upload uses the validated
bytes directly. Conversation history stores only the file card, and duplicate
generation completions within a turn do not resend the attachment. The
generated directory is ignored by Git, including in workspaces with older
config-repo templates. An image is not written if Git reports that its path
is tracked or cannot verify the exclusion.

An import or upload failure appears in the web conversation while the turn
continues. The saved image remains available from its card if the workspace
allows downloads of that path. When `files.exclude` hides the path, the
conversation explains the restriction without offering a download. A failed
send is left for explicit follow-up because the remote channel may already
have received it.
