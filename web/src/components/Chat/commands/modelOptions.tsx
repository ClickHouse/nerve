import { groupModels, modelLabel, type ModelEntry } from '../../../utils/modelNames';
import { starKey } from '../../../stores/starredModelsStore';
import { BackendIcon } from '../ModelSelector';
import type { SlashOption } from './slashCommands';

/**
 * The choices of `/model`: the starred models, then the others by provider.
 * `models` are the models that this chat can switch to.
 */
export function modelOptions({ models, backendOrder, starred, isCurrent, newChat, pick }: {
  models: ModelEntry[];
  backendOrder: string[];
  starred: string[];
  isCurrent: (model: ModelEntry) => boolean;
  newChat: boolean;
  pick: (backend: string, id: string) => void;
}): SlashOption[] {
  const option = (model: ModelEntry, group: string): SlashOption => ({
    key: starKey(model.backend, model.id),
    label: modelLabel(model.id),
    keywords: model.id,
    group,
    icon: <BackendIcon backend={model.backend} />,
    current: isCurrent(model),
    pick: () => pick(model.backend, model.id),
  });
  const isStarred = (m: ModelEntry) => starred.includes(starKey(m.backend, m.id));
  const groups = groupModels(models.filter(m => !isStarred(m)), backendOrder);
  const only = groups.length === 1 && !newChat ? 'Model for this chat' : null;
  return [
    ...starred
      .map(key => models.find(m => starKey(m.backend, m.id) === key))
      .filter((m): m is ModelEntry => m !== undefined)
      .map(m => option(m, 'Starred')),
    ...groups.flatMap(g => g.models.map(m => option(m, only ?? g.label))),
  ];
}

/** Which models a chat that has started cannot switch to, in words. */
export function otherModelsNote(models: ModelEntry[], backendOrder: string[]): string | undefined {
  const labels = groupModels(models, backendOrder).map(g => g.label);
  if (labels.length === 0) return undefined;
  return `${new Intl.ListFormat('en').format(labels)} models need a new chat`;
}
