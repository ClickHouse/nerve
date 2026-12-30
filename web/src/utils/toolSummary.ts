export function getToolSummary(tool: string, input: Record<string, unknown>): string {
  const truncate = (s: string, max = 60) => s.length > max ? s.slice(0, max) + '...' : s;

  switch (tool) {
    case 'Read':
      return truncate(String(input.file_path || ''));
    case 'Write':
    case 'Edit':
      return truncate(String(input.file_path || ''));
    case 'Bash':
      return truncate(String(input.command || ''));
    case 'Grep':
      return truncate(String(input.pattern || ''));
    case 'Glob':
      return truncate(String(input.pattern || ''));
    case 'WebSearch':
      return truncate(String(input.query || ''));
    case 'WebFetch':
      return truncate(String(input.url || ''));
    default: break;
  }

  // Session tools (mcp__nerve__session_create, ...)
  const sessionTool = /(?:^|__)session_(create|send|wait|stop|list)$/.exec(tool)?.[1];
  if (sessionTool === 'create') {
    const parts = [input.backend, input.model, input.title].filter(
      (v): v is string => typeof v === 'string' && v.length > 0,
    );
    return truncate(parts.length ? parts.join(' · ') : String(input.prompt || ''));
  }
  if (sessionTool === 'send') {
    return truncate(`${String(input.session_id || '')}: ${String(input.message || '')}`);
  }
  if (sessionTool === 'wait') {
    const ids = Array.isArray(input.session_ids) ? input.session_ids.join(', ') : '';
    return truncate(input.wait_seconds ? `${ids} (${String(input.wait_seconds)} s)` : ids);
  }
  if (sessionTool === 'stop') return truncate(String(input.session_id || ''));
  if (sessionTool === 'list') return input.status ? String(input.status) : '';

  // MCP source tools
  if (tool.includes('list_sources')) {
    const consumer = String(input.consumer || '');
    return consumer ? `consumer="${consumer}"` : '';
  }
  if (tool.includes('poll_all')) {
    return `consumer="${String(input.consumer || '')}"`;
  }
  if (tool.includes('poll_source')) {
    const source = String(input.source || '');
    const consumer = String(input.consumer || '');
    return source ? `${source} (${consumer})` : consumer;
  }
  if (tool.includes('read_source')) {
    return truncate(String(input.source || ''));
  }

  // For MCP tools, show the first string value
  for (const val of Object.values(input)) {
    if (typeof val === 'string' && val.length > 0) {
      return truncate(val);
    }
  }
  return '';
}
