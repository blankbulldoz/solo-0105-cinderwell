export const el = (id) => document.getElementById(id);
const states = { draft: '草稿', sealed: '已封存', retired: '已撤名' };
const kinds = {
  draft_opened: '开槽', append_committed: '分段已接纳', slot_sealed: '封存完成',
  ticket_issued: '签发读票', ticket_closed: '关闭读票', ticket_expired: '读票到期',
  read_entered: '读流入场', read_left: '读流离场', slot_retired: '撤下槽名',
  draft_aborted: '撤销草稿', draft_failed: '草稿写入中止', append_refused: '分段被拒', sweep: '回收轮次',
  policy_published: '发布策略', policy_restored: '恢复策略', refusal: '请求已拒绝', disk_error: '介质操作失败',
};
const bytes = (n) => n.toLocaleString('zh-CN');

export function notice(text, error = false) {
  const display = el('notice');
  display.textContent = text;
  display.hidden = text === '';
  display.dataset.error = String(error);
}

export function connection(live) {
  el('connection').textContent = live ? '服务在线' : '连接中断';
  el('connection').classList.toggle('live', live);
}

export function meters(status, process) {
  const policy = status.policy.values;
  el('charge').textContent = `${bytes(status.charged_bytes)} B`;
  el('space-meter').value = 100 * status.charged_bytes / policy.limit_bytes;
  el('space-meter').title = `上限 ${bytes(policy.limit_bytes)} 字节`;
  el('reads').textContent = `${status.active_reads} / ${policy.max_reads}`;
  el('retired').textContent = status.retired_count;
  el('edition').textContent = `第 ${status.policy.edition} 代`;
  el('process').textContent = process.proc ? `进程 ${process.pid} · ${process.proc.threads} 线程` : `进程 ${process.pid}`;
}

export function processSample(process) {
  el('sampling').textContent = process.proc ? 'Linux 进程累计值' : '通用进程计数';
  const stats = [
    ['进程读取字节计数', process.proc ? `${bytes(process.proc.io.rchar)} B` : '未提供'],
    ['常驻内存', process.proc ? `${bytes(process.proc.rss_kib)} KiB` : '未提供'],
    ['用户态 CPU 时间', `${process.cpu_user_s.toFixed(3)} 秒`],
    ['暂存卷可用空间', `${(process.disk_free / (1024 ** 3)).toFixed(2)} GiB`],
  ];
  el('process-sample').replaceChildren(...stats.map(([label, value]) => {
    const group = document.createElement('div');
    const term = document.createElement('dt');
    const description = document.createElement('dd');
    term.textContent = label;
    description.textContent = value;
    group.append(term, description);
    return group;
  }));
}

export function slots(list, current, select) {
  const rows = list.map((slot) => {
    const row = document.createElement('tr');
    const cell = row.insertCell();
    const button = document.createElement('button');
    const identity = document.createElement('small');
    identity.textContent = slot.id.slice(0, 10);
    identity.title = slot.id;
    button.className = 'slot-button';
    button.textContent = slot.name;
    button.append(identity);
    button.addEventListener('click', () => select(slot.id));
    button.setAttribute('aria-pressed', String(slot.id === current));
    row.classList.toggle('selected', slot.id === current);
    cell.append(button);
    for (const value of [states[slot.state], `${bytes(slot.written)} / ${bytes(slot.size)} B`, slot.tickets, slot.readers]) {
      row.insertCell().textContent = value;
    }
    if (slot.state === 'draft' && slot.covered !== slot.written) {
      row.cells[2].title = `已接纳 ${bytes(slot.covered)} 字节，连续前缀 ${bytes(slot.written)} 字节`;
      row.cells[2].textContent += `（存 ${bytes(slot.covered)}）`;
    }
    return row;
  });
  if (!rows.length) {
    const row = document.createElement('tr');
    const cell = row.insertCell();
    cell.colSpan = 5;
    cell.textContent = '暂存为空。开槽后可以追加一段内容。';
    rows.push(row);
  }
  const table = el('slot-list');
  const focused = [...table.querySelectorAll('button')].indexOf(document.activeElement);
  table.replaceChildren(...rows);
  if (focused >= 0) table.querySelectorAll('button')[focused]?.focus({ preventScroll: true });
}

export function selection(slot, ticket) {
  el('selection').textContent = slot ? `${slot.name} · ${slot.id.slice(0, 10)} · ${states[slot.state]}` : '从暂存槽表选择一个槽';
  el('draft-controls').hidden = slot?.state !== 'draft';
  el('seal-controls').hidden = slot?.state !== 'sealed';
  el('read').hidden = !ticket;
  if (ticket) el('ticket-label').textContent = `读票 ${ticket.ticket.slice(0, 10)} · 槽身份 ${ticket.id.slice(0, 10)} · ${ticket.size} 字节`;
}

export function journal(data) {
  el('event-count').textContent = data.gap ? '仅显示保留窗口' : `共 ${data.latest} 项`;
  const list = data.events.slice(-18).reverse().map((event) => {
    const item = document.createElement('li');
    const sequence = document.createElement('span');
    sequence.textContent = `#${event.seq}`;
    const subject = event.id?.slice(0, 10) || (event.edition ? `第 ${event.edition} 代` : '');
    item.textContent = [kinds[event.kind] || '事件', subject].filter(Boolean).join(' · ');
    item.append(sequence);
    return item;
  });
  if (!list.length) {
    const empty = document.createElement('li');
    empty.textContent = '尚无业务事件。';
    list.push(empty);
  }
  el('events').replaceChildren(...list);
}

export function policyForm(policy) {
  for (const [key, value] of Object.entries(policy.values)) el('policy').elements.namedItem(key).value = value;
  el('edit-edition').textContent = `以第 ${policy.edition} 代为发布前置条件`;
}
