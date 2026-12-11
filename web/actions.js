import { request, save } from './client.js';
import { el, notice } from './paint.js';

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
  button('retire-all', async () => {
    const items = state.status.slots
      .filter((slot) => slot.state === 'sealed')
      .map((slot) => ({ name: slot.name, id: slot.id }));
    if (!items.length) throw new Error('当前没有在册的已封存槽。');
    const result = await request('retirements', 'POST', { items });
    return `已整批撤下 ${result.count} 个槽名，原读票可继续使用。`;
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
