/**
 * Published artifacts: what `GET /api/auth/me` says of them, and what
 * `POST /api/artifacts/publish` answers (`nerve/gateway/routes/artifacts.py`).
 */

/**
 * The `artifacts` member of `GET /api/auth/me`: there only in hosted mode.
 */
export interface ViewerArtifacts {
  /** The Preview tab has the Publish button (`artifacts.publish`). */
  publish: boolean;
  /** The origin of the artifact viewer (`artifacts.viewer_origin`), or null. */
  viewer_origin: string | null;
}

/** One artifact of `GET /api/artifacts`: the highest version that this agent published. */
export interface Artifact extends Omit<PublishedArtifact, 'changed_after'> {
  /** The path of the bundle, relative to the workspace. */
  path: string;
  published_at: string;
  /** The session that published it, or null for the Publish button. */
  session_id: string | null;
}

/** `POST /api/artifacts/publish`: a complete version of an artifact. */
export interface PublishedArtifact {
  artifact_id: string;
  version: number;
  /** The viewer address of the artifact, for people. */
  viewer_url: string;
  expires_at: string;
  title: string;
  /** A file changed while it was published: this version has the earlier state. */
  changed_after?: boolean;
}
