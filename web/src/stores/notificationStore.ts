import { create } from 'zustand';
import { api } from '../api/client';
import { tellNotificationsChanged } from '../utils/browserAlerts';

export interface Notification {
  id: string;
  session_id: string;
  session_title: string | null;
  type: 'notify' | 'question' | 'approval';
  title: string;
  body: string;
  priority: string;
  status: string;
  options: string[] | null;
  answer: string | null;
  // The transport the answer came through (`web`, `telegram`, `slack`).
  answered_by: string | null;
  // The person who answered. Null for a chat-channel answer, which names no
  // person, and on rows from before it was recorded. On a snoozed approval
  // that is still pending: the person who snoozed it.
  answered_by_actor_id?: string | null;
  // The person who dismissed the row.
  dismissed_by_actor_id?: string | null;
  answered_at: string | null;
  created_at: string;
  expires_at: string | null;
  // Set while a snoozed row waits for the maintenance tick to fan it
  // back out. Present on pending rows only; cleared on re-delivery.
  redeliver_at?: string | null;
  // How many times the row has been re-delivered (snooze round trips).
  redelivery_count?: number;
  target_kind?: string | null;
  target_id?: string | null;
  // Optional label map for approval-kind rows: value -> human label.
  // Sent on the WS notification payload and stored on the row metadata.
  option_labels?: Record<string, string> | null;
  metadata?: string | Record<string, unknown> | null;
  // Why the action of an answered approval failed, from the answer event.
  // The row has it in the metadata. See `dispatchError`.
  dispatch_error?: string | null;
}

/** `target_kind` of an offer to install a skill of the organization's library. */
export const LIBRARY_INSTALL_KIND = 'library-install';

function metadataObject(metadata: Notification['metadata']): Record<string, unknown> {
  if (!metadata) return {};
  if (typeof metadata === 'object') return metadata;
  try {
    const parsed: unknown = JSON.parse(metadata);
    return parsed && typeof parsed === 'object' ? (parsed as Record<string, unknown>) : {};
  } catch {
    return {};
  }
}

/**
 * The plan and the task that a notification is about. The server stores
 * them as `plan_id` and `task_id` in the metadata, for example on the
 * notification that a proposed plan sends.
 */
export function notificationRefs(notif: Notification): { planId: string | null; taskId: string | null } {
  const meta = metadataObject(notif.metadata);
  const text = (value: unknown) => (typeof value === 'string' && value ? value : null);
  return { planId: text(meta.plan_id), taskId: text(meta.task_id) };
}

/** Why the action of an answered approval failed, as a sentence; '' when it did not. */
export function dispatchError(notif: Notification): string {
  const error = notif.dispatch_error ?? metadataObject(notif.metadata).dispatch_error;
  return typeof error === 'string' ? error : '';
}

// A deterministic suppression rule. Matched notify's are persisted as
// status='silenced' and not delivered; priority is never changed.
export interface Silence {
  id: string;
  pattern: string;
  action: string;
  reason: string;
  // Origin of the rule: `web` or the session id of the tool call.
  created_by: string;
  // Who created the rule and on whose behalf. Null on older rows.
  created_by_actor_id?: string | null;
  caused_by_actor_id?: string | null;
  created_at: string;
  expires_at: string | null;
  hit_count: number;
  last_hit_at: string | null;
  override_count: number;
  last_override_at: string | null;
  enabled: number;
}

interface NotificationState {
  notifications: Notification[];
  /** Pending rows, also those that the filters and the limit leave out of `notifications`. */
  pendingCount: number;
  /** The pending questions and approvals among `pendingCount`. */
  pendingAnswerCount: number;
  filter: string;
  typeFilter: string;
  loading: boolean;
  toastQueue: Notification[];
  silences: Silence[];
  /**
   * Rows read one at a time, for the questions in a chat transcript. Null:
   * the row could not be read. The answer and expiry events update these
   * rows, the list and the toasts alike.
   */
  byId: Record<string, Notification | null>;

  loadNotifications: () => Promise<void>;
  setFilter: (f: string) => void;
  setTypeFilter: (f: string) => void;
  /** Reads a row into `byId`, once. */
  fetchNotification: (id: string) => Promise<void>;
  /** Resolves true when the server took the answer. */
  answerNotification: (id: string, answer: string) => Promise<boolean>;
  /**
   * Resolves true when the server dismissed the row. A question or an
   * approval then ends without an answer.
   */
  dismissNotification: (id: string) => Promise<boolean>;
  dismissAll: () => Promise<void>;
  handleWSNotification: (data: any) => void;
  handleWSNotificationAnswered: (data: any) => void;
  handleWSNotificationExpired: (data: any) => void;
  handleWSNotificationDismissed: (data: any) => void;
  dismissToast: (id: string) => void;
  loadSilences: () => Promise<void>;
  addSilence: (pattern: string, reason: string, ttlHours: number) => Promise<void>;
  removeSilence: (id: string) => Promise<void>;
}

/** A question or an approval: a row that waits for an answer from the person. */
function waitsForAnswer(type: Notification['type']): boolean {
  return type === 'question' || type === 'approval';
}

/** The rows that `fetchNotification` is reading, so that it reads each row once. */
const reading = new Set<string>();

type Copies = Pick<NotificationState, 'notifications' | 'toastQueue' | 'byId'>;

/** The same change on every copy of a row: the list, the toasts and `byId`. */
function patchCopies(s: Copies, id: string, patch: Partial<Notification>): Copies {
  const update = (n: Notification) => (n.id === id ? { ...n, ...patch } : n);
  const row = s.byId[id];
  return {
    notifications: s.notifications.map(update),
    toastQueue: s.toastQueue.map(update),
    byId: row ? { ...s.byId, [id]: { ...row, ...patch } } : s.byId,
  };
}

export const useNotificationStore = create<NotificationState>((set, get) => ({
  notifications: [],
  pendingCount: 0,
  pendingAnswerCount: 0,
  filter: 'pending',
  typeFilter: '',
  loading: true,
  toastQueue: [],
  silences: [],
  byId: {},

  loadNotifications: async () => {
    try {
      const { filter, typeFilter } = get();
      const data = await api.listNotifications(filter || undefined, typeFilter || undefined);
      set({
        notifications: data.notifications,
        pendingCount: data.pending_count,
        pendingAnswerCount: data.pending_answer_count,
        loading: false,
      });
    } catch (e) {
      console.error('Failed to load notifications:', e);
      set({ loading: false });
    }
  },

  setFilter: (f: string) => {
    set({ filter: f });
    get().loadNotifications();
  },

  setTypeFilter: (f: string) => {
    set({ typeFilter: f });
    get().loadNotifications();
  },

  fetchNotification: async (id: string) => {
    if (id in get().byId || reading.has(id)) return;
    reading.add(id);
    let row: Notification | null = null;
    try {
      row = await api.getNotification(id);
    } catch (e) {
      console.error('Failed to load notification:', e);
    } finally {
      reading.delete(id);
    }
    set(s => ({ byId: { ...s.byId, [id]: row } }));
  },

  answerNotification: async (id: string, answer: string) => {
    let ok = true;
    try {
      await api.answerNotification(id, answer);
    } catch (e) {
      console.error('Failed to answer notification:', e);
      ok = false;
    }
    get().loadNotifications();
    // Read the row again and update every copy: the answer event does not
    // come while the socket is down. When the server refuses the answer, the
    // row can have an answer from a different place, so wait for the row.
    const reread = api.getNotification(id)
      .then(row => set(s => {
        const copies = patchCopies(s, id, row);
        // An answered row leaves the list of pending rows. When its action
        // failed and no chat shows the row, a toast says so.
        const unseen = !!dispatchError(row) && !s.byId[id] && !s.toastQueue.some(n => n.id === id);
        return unseen ? { ...copies, toastQueue: [...copies.toastQueue, row] } : copies;
      }))
      .catch(e => console.error('Failed to reload notification:', e));
    if (!ok) await reread;
    return ok;
  },

  dismissNotification: async (id: string) => {
    let ok = true;
    try {
      await api.dismissNotification(id);
      set(s => patchCopies(s, id, { status: 'dismissed' }));
      tellNotificationsChanged();
    } catch (e) {
      console.error('Failed to dismiss notification:', e);
      ok = false;
      // The row can have an answer from a different place: read it again.
      await api.getNotification(id)
        .then(row => set(s => patchCopies(s, id, row)))
        .catch(err => console.error('Failed to reload notification:', err));
    }
    get().loadNotifications();
    return ok;
  },

  dismissAll: async () => {
    try {
      await api.dismissAllNotifications();
      // The server dismisses the pending `notify` rows only.
      set(s => ({ toastQueue: s.toastQueue.filter(n => n.type !== 'notify') }));
      get().loadNotifications();
      tellNotificationsChanged();
    } catch (e) {
      console.error('Failed to dismiss all:', e);
    }
  },

  handleWSNotification: (data: any) => {
    const silenced = data.silenced === true;
    const redelivered = data.redelivered === true;
    const notif: Notification = {
      id: data.notification_id,
      session_id: data.session_id,
      session_title: null,
      type: data.notification_type,
      title: data.title,
      body: data.body,
      priority: data.priority,
      status: silenced ? 'silenced' : 'pending',
      options: data.options,
      answer: null,
      answered_by: null,
      answered_by_actor_id: null,
      dismissed_by_actor_id: null,
      answered_at: null,
      created_at: new Date().toISOString(),
      expires_at: null,
      redeliver_at: null,
      redelivery_count: data.redelivery_count ?? 0,
      target_kind: data.target_kind ?? null,
      target_id: data.target_id ?? null,
      option_labels: data.option_labels ?? null,
      // Carry the silence context inline so the greyed row can render
      // the reason/pattern without a metadata round-trip. `data.metadata`
      // holds the plan and task that the notification names.
      metadata: silenced
        ? {
            ...(data.metadata ?? {}),
            silenced_by: data.silenced_by ?? null,
            silence_reason: data.silence_reason ?? '',
            silence_pattern: data.silence_pattern ?? '',
          }
        : data.metadata ?? null,
    };

    set(s => {
      // A re-delivered (previously snoozed) row already exists in the
      // list — refresh it in place and move it to the top instead of
      // duplicating. Its pending count was never decremented on snooze,
      // so it doesn't count again.
      const existing = redelivered
        ? s.notifications.find(n => n.id === notif.id)
        : undefined;
      const rest = existing
        ? s.notifications.filter(n => n.id !== notif.id)
        : s.notifications;
      return {
        notifications: [existing ? { ...existing, ...notif } : notif, ...rest],
        // A silenced notification was NOT delivered/escalated — it does not
        // count as pending and never raises a toast/sound. A re-delivered
        // row was already pending (snooze never decremented it), so it
        // must not count twice.
        pendingCount: silenced || redelivered ? s.pendingCount : s.pendingCount + 1,
        pendingAnswerCount: silenced || redelivered || !waitsForAnswer(notif.type)
          ? s.pendingAnswerCount
          : s.pendingAnswerCount + 1,
        toastQueue: silenced ? s.toastQueue : [...s.toastQueue, notif],
      };
    });
  },

  handleWSNotificationAnswered: (data: any) => {
    // A snoozed approval stays pending server-side — mirror that: keep
    // the row actionable, stamp when it will resurface, leave the
    // pending count alone (matches the server's pending_count).
    if (data.approval_status === 'snoozed') {
      set(s => patchCopies(s, data.notification_id, {
        status: 'pending',
        redeliver_at: data.snooze_until ?? null,
        answered_by_actor_id: data.actor_id ?? null,
      }));
      return;
    }
    set(s => ({
      ...patchCopies(s, data.notification_id, {
        status: 'answered',
        answer: data.answer,
        answered_by: data.answered_by,
        answered_by_actor_id: data.actor_id ?? null,
        answered_at: data.answered_at ?? null,
        dispatch_error: data.dispatch_error || null,
      }),
      // Only a question or an approval takes an answer.
      pendingCount: Math.max(0, s.pendingCount - 1),
      pendingAnswerCount: Math.max(0, s.pendingAnswerCount - 1),
    }));
  },

  handleWSNotificationExpired: (data: any) => {
    set(s => {
      // The server sends this event for a question or an approval that was
      // pending. A filter or the limit can leave the row out of the list.
      const row = s.notifications.find(n => n.id === data.notification_id);
      const removed = !row || row.status === 'pending' ? 1 : 0;
      return {
        ...patchCopies(s, data.notification_id, { status: 'expired' }),
        pendingCount: Math.max(0, s.pendingCount - removed),
        pendingAnswerCount: Math.max(0, s.pendingAnswerCount - removed),
      };
    });
  },

  handleWSNotificationDismissed: (data: any) => {
    set(s => {
      // The server sends this event for a row that it took from pending. A
      // filter or the limit can leave the row out of the list; a question in
      // the chat can then be in `byId` only.
      const id = data.notification_id;
      const row = s.notifications.find(n => n.id === id) ?? s.byId[id];
      const removed = !row || row.status === 'pending' ? 1 : 0;
      return {
        ...patchCopies(s, id, { status: 'dismissed', dismissed_by_actor_id: data.actor_id ?? null }),
        pendingCount: Math.max(0, s.pendingCount - removed),
        pendingAnswerCount: waitsForAnswer(data.notification_type)
          ? Math.max(0, s.pendingAnswerCount - removed)
          : s.pendingAnswerCount,
      };
    });
  },

  dismissToast: (id: string) => {
    set(s => ({ toastQueue: s.toastQueue.filter(n => n.id !== id) }));
  },

  loadSilences: async () => {
    try {
      const data = await api.listSilences();
      set({ silences: data.silences });
    } catch (e) {
      console.error('Failed to load silences:', e);
    }
  },

  addSilence: async (pattern: string, reason: string, ttlHours: number) => {
    try {
      await api.createSilence(pattern, reason, ttlHours);
      get().loadSilences();
    } catch (e) {
      console.error('Failed to create silence:', e);
      throw e;
    }
  },

  removeSilence: async (id: string) => {
    try {
      await api.deleteSilence(id);
      get().loadSilences();
    } catch (e) {
      console.error('Failed to delete silence:', e);
    }
  },
}));
