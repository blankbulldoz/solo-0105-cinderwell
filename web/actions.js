import { request, save } from './client.js';
import { el, notice, relayProgress } from './paint.js';

export function bind(state, refresh, loadPolicy) {
  let busy = false;
  const run = (action) => async (event) => {
    event.preventDefault();
    if (busy) return;
    busy = true;
    notice('');
    try {
      notice(await action(event.currentTarget));
      await refresh();
    } catch (error) {
      notice(error.message, true);
    } finally {
      busy = false;
    }
  };
  const form = (id, action) => el(id).addEventListener('submit', run(action));
  const button = (id, action) => el(id).addEventListener('click', run(action));
  const selected = () => {
    const slot = state.status?.slots.find((item) => item.id === state.selected);
    if (!slot) throw new Error('请先选择槽位。');
    return slot;
  };
  form('create', async (node) => {
    const data = new FormData(node);
    const slot = await request('slots', 'POST', { name: data.get('name'), size: Number(data.get('size')) });
    state.selected = slot.id;
    return `槽 ${slot.name} 已接纳。`;
  });
  form('append', async (node) => {
    const slot = selected();
    const chunk = new TextEncoder().encode(new FormData(node).get('chunk'));
    const written = await request(`drafts/${slot.id}?offset=${slot.written}`, 'PUT', chunk);
    node.reset();
    return `已接纳 ${written.written} 字节。`;
  });
  button('seal', async () => {
    const slot = await request(`drafts/${selected().id}/seal`, 'POST');
    return `封存完成，摘要 ${slot.sha256}。`;
  });
  button('abort', async () => {
    await request(`drafts/${selected().id}/abort`, 'POST');
    return '草稿已撤销，等待回收。';
  });
  form('issue', async (node) => {
    state.ticket = await request(`slots/${selected().name}/ticket`, 'POST', { ttl_ms: Number(new FormData(node).get('ttl')) });
    return '读票已签发。';
  });
  form('read', async (node) => {
    const ticket = state.ticket;
    const parts = new URLSearchParams();
    for (const [key, value] of new FormData(node)) if (value !== '') parts.set(key, value);
    const data = await request(`read/${ticket.ticket}?${parts}`);
    save(data, ticket);
    return `读到 ${data.size} 字节。`;
  });
  button('close', async () => {
    await request(`read/${state.ticket.ticket}/close`, 'POST');
    state.ticket = null;
    return '读票已关闭。';
  });
  button('retire', async () => {
    const slot = selected();
    await request(`slots/${slot.name}/retire`, 'POST', { id: slot.id });
    return '槽名已撤下，原读票可继续使用。';
  });
  form('relay-query', async (node) => {
    const ticket = String(new FormData(node).get('ticket') || '').trim();
    const data = await request(`read/${encodeURIComponent(ticket)}/progress`);
    relayProgress(data);
    return `可靠续读起点 ${data.resume} 字节（${(data.resume / 1024).toFixed(1)} KiB）。`;
  });
  button('relay-use-current', async () => {
    if (!state.ticket) throw new Error('请先在槽位操作中签发读票。');
    el('relay-ticket').value = state.ticket.ticket;
    const data = await request(`read/${state.ticket.ticket}/progress`);
    relayProgress(data);
    return '已载入当前读票的接力消费进度。';
  });
  form('relay-ack', async (node) => {
    const formData = new FormData(node);
    const ticket = el('relay-ticket').value.trim();
    if (!ticket) throw new Error('请先查询或填入接力读票 token。');
    const payload = {
      start: Number(formData.get('start')),
      end: Number(formData.get('end')),
      worker: String(formData.get('worker') || '').trim() || null,
    };
    const key = String(formData.get('key') || '').trim();
    if (key) payload.key = key;
    const result = await request(`read/${encodeURIComponent(ticket)}/progress/ack`, 'POST', payload);
    relayProgress(result.progress);
    node.reset();
    return `已确认 [${payload.start}, ${payload.end})，连续前缀推进到 ${result.progress.resume} 字节。`;
  });
  button('reap', async () => {
    const result = await request('reap', 'POST');
    return `本轮回收 ${result.removed.length} 个，${result.failed.length} 个暂未能删除。`;
  });
  button('reload', async () => {
    await loadPolicy();
    return '已装载现行值。';
  });
  form('policy', async (node) => {
    const values = Object.fromEntries([...new FormData(node)].map(([key, value]) => [key, Number(value)]));
    const result = await request('policy', 'POST', { expected: state.editEdition, values });
    await loadPolicy(result);
    return `第 ${result.edition} 代已发布。`;
  });
  button('restore', async () => {
    const result = await request('policy/restore', 'POST', { expected: state.editEdition });
    await loadPolicy(result);
    return `前一策略已在第 ${result.edition} 代恢复。`;
  });
}
