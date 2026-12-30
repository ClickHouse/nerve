/**
 * Chat shares: a person shares a chat, or one answer of it, as an artifact
 * (`nerve/gateway/routes/chat_shares.py`). The routes exist only in hosted
 * mode with `artifacts.publish`. `message_id` is null for the whole chat.
 */

/** One share of a chat, with its last version: `GET /api/sessions/{id}/shares`. */
export interface ChatShare {
  /** The assistant message of a shared answer; null for the whole chat. */
  message_id: number | null;
  artifact_id: string;
  version: number;
  /** The viewer address of the artifact, for people. */
  viewer_url: string;
  title: string;
  updated_at: string;
}

export interface ChatShareList {
  shares: ChatShare[];
}

/** The earlier share of the same chat or answer. */
export interface ChatShareExisting {
  artifact_id: string;
  version: number;
  viewer_url: string;
  title: string;
}

/** A diagram or chart of the share, for the browser to draw as SVG. */
export interface ChatSharePictureSource {
  /** `mermaid`, `vega-lite`, `vega` or `svg`. */
  kind: string;
  /** The body of the fence, as the chat gives it to the renderer. */
  source: string;
}

/** `POST /api/sessions/{id}/shares/prepare`: what a share holds. */
export interface ChatSharePreparation {
  /** The title to start with. */
  title: string;
  existing: ChatShareExisting | null;
  counts: { messages: number; images: number; pictures: number; tool_calls: number };
  /** Files that are not images, images that are not available, and widgets. */
  left_out: { files: number; images: number; widgets: number };
  /** The names of the people that the share shows. */
  names: string[];
  /** Texts that look like a credential, by kind. Counts only. */
  warnings: { kind: string; label: string; count: number }[];
  pictures: ChatSharePictureSource[];
  limits: {
    max_pictures: number;
    /** The most UTF-8 bytes of one SVG. */
    max_picture_bytes: number;
    /** The most UTF-8 bytes of all SVGs of one share together. */
    max_picture_total_bytes: number;
  };
}

/** A picture that the browser drew, for `POST /api/sessions/{id}/shares`. */
export interface ChatSharePicture extends ChatSharePictureSource {
  svg: string;
}

/** The body of `POST /api/sessions/{id}/shares`. */
export interface ChatShareRequest {
  message_id: number | null;
  title: string;
  pictures: ChatSharePicture[];
}

/** `POST /api/sessions/{id}/shares`: the version of the share. */
export interface ChatShareResult {
  message_id: number | null;
  artifact_id: string;
  version: number;
  viewer_url: string;
  expires_at: string;
  title: string;
  changed_after: boolean;
  /** The artifact of the earlier share was gone (unpublished or expired): this is a new one. */
  new_artifact: boolean;
}
