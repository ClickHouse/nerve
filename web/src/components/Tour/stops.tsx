import type { ReactNode } from 'react';

/**
 * An element that a stop points at: the first visible one with this
 * `data-tour` attribute. A page without it (no plans yet) shows no highlight.
 */
export interface TourTarget {
  id: string;
  /** Outline it as well: a control that the text names. */
  ring?: boolean;
}

export interface TourStop {
  /** The page, which is also the entry of the nav rail to point at. */
  path: string;
  /** The label of that entry. */
  label: string;
  title: string;
  text: ReactNode[];
  targets: TourTarget[];
  /** The target that the card stands beside, in the place of the nav entry. */
  beside?: string;
}

/** The stops, in the order of the nav rail. */
export const TOUR_STOPS: TourStop[] = [
  {
    path: '/chat',
    label: 'Chat',
    title: 'Talk to your agent',
    text: [
      'Use one chat for each topic. Your agent keeps working when you close the tab.',
      <>Is a chat getting long? Click the meter at the top right, then <b>Compact</b>.</>,
    ],
    targets: [{ id: 'session-list' }, { id: 'context-meter', ring: true }],
    beside: 'session-list',
  },
  {
    path: '/notifications',
    label: 'Notifs',
    title: 'Where it asks you',
    text: [
      'When your agent needs an answer, the question waits here.',
      <>The rest is for your information. <b>Dismiss All</b> clears it and keeps the questions.</>,
    ],
    targets: [{ id: 'question' }, { id: 'dismiss-all', ring: true }],
  },
  {
    path: '/tasks',
    label: 'Tasks',
    title: 'Everything it works on',
    text: [
      'Each card is one piece of work, and its status shows how far it is.',
      <>Add one with <b>New Task</b>, or ask for it in a chat.</>,
    ],
    targets: [{ id: 'tasks' }, { id: 'new-task', ring: true }],
  },
  {
    path: '/plans',
    label: 'Plans',
    title: 'Read it, then decide',
    text: [
      'For bigger work, your agent writes a plan first and waits for you.',
      'Open the plan, then approve it, decline it, or ask for changes.',
    ],
    targets: [{ id: 'plan', ring: true }],
  },
  {
    path: '/skills',
    label: 'Skills',
    title: 'How it does things',
    text: [
      'A skill is a set of steps that your agent follows, such as how your team reviews pull requests.',
      'To add one, show your agent how a job is done and ask it to write a skill.',
    ],
    targets: [{ id: 'skills' }],
  },
  {
    path: '/cron',
    label: 'Cron',
    title: 'What runs without you',
    text: [
      'These jobs start on their own, and each run costs money.',
      'Turn a job off here, or ask your agent to run it less often.',
    ],
    targets: [{ id: 'cron-jobs' }, { id: 'cron-job' }, { id: 'cron-active', ring: true }],
  },
];

/** The card after the last stop. It stands above the message box. */
export const TOUR_END = {
  path: '/chat',
  title: 'You can also just ask',
  text: 'Your agent can do or explain anything you saw here. Try one of these:',
  target: 'composer',
  prompts: [
    'What can you do for me here, and what would you need access to?',
    'Every weekday at 9:00, send me what changed in my projects since yesterday.',
    'Remember that I like short answers with the main point first.',
  ],
};

/** The `data-tour` value of an entry of the nav rail. */
export function navTarget(path: string): string {
  return `nav:${path}`;
}
