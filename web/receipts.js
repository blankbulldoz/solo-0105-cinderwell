import { request } from './client.js';
import { el } from './paint.js';

const OUTCOME_TEXT = {
  accepted: '已接纳',
  replayed: '重放命中',
  contended: '争用失败',
  reused: '标识复用',
  incomplete: '请求截断',
  rejected: '已拒绝',
};

const badgeClass = (outcome) => `receipt-badge ${outcome}`;

function shortHash(value) {
  return value ? `${value.slice(0, 12)}…` : '—';
}

function rowCell(text, mono = false) {
  const cell = document.createElement('td');
  cell.textContent = text;
  if (mono) cell.className = 'mono';
  return cell;
}

export function renderReceipt(view) {
  const box = el('receipt-result');
  box.replaceChildren();

  const head = document.createElement('div');
  head.className = 'receipt-head';
  const badge = document.createElement('span');
  badge.className = badgeClass(view.state);
  badge.textContent = OUTCOME_TEXT[view.state] || view.state;
  const title = document.createElement('strong');
  title.className = 'mono';
  title.textContent = view.request_id;
  head.append(badge, title);
  box.append(head);

  const grid = document.createElement('dl');
  grid.className = 'receipt-facts';
  const facts = [
    ['槽身份', view.slot?.id || view.slot_id, true],
    ['槽状态', view.slot?.state || '—', false],
    ['偏移 / 长度', `${view.offset} / ${view.length} B`, false],
    ['段摘要 SHA-256', view.sha256 || '（无完整正文）', true],
    ['接纳后进度', view.written === null || view.written === undefined ? '—' : `${view.written} B`, false],
    ['重放次数', String(view.replay_count || 0), false],
  ];
  if (view.reason) facts.push(['拒绝原因', view.reason, true]);
  if (view.holder?.request_id) {
    facts.push(['占用该偏移的凭证', `${view.holder.request_id}（${shortHash(view.holder.sha256)}）`, true]);
  }
  if (view.slot?.sha256) facts.push(['封存摘要', view.slot.sha256, true]);
  for (const [label, value, mono] of facts) {
    const group = document.createElement('div');
    const term = document.createElement('dt');
    const detail = document.createElement('dd');
    term.textContent = label;
    detail.textContent = value;
    if (mono) detail.className = 'mono';
    detail.title = typeof value === 'string' ? value : '';
    group.append(term, detail);
    grid.append(group);
  }
  box.append(grid);

  const attempts = view.attempts || [];
  if (attempts.length) {
    const history = document.createElement('details');
    history.className = 'receipt-history';
    const summary = document.createElement('summary');
    summary.textContent = `尝试轨迹（${attempts.length}）`;
    const list = document.createElement('ul');
    list.className = 'receipt-trace';
    for (const row of attempts.slice(-12).reverse()) {
      const item = document.createElement('li');
      const tag = document.createElement('span');
      tag.className = badgeClass(row.outcome);
      tag.textContent = OUTCOME_TEXT[row.outcome] || row.outcome;
      const detail = document.createElement('span');
      detail.className = 'mono';
      detail.textContent = `#${row.seq} · offset=${row.offset ?? '—'} · ${row.length ?? '—'}B`
        + (row.reason ? ` · ${row.reason}` : '')
        + (row.received !== undefined && row.received !== null ? ` · 实收 ${row.received}/${row.declared}` : '')
        + (row.sha256 ? ` · ${shortHash(row.sha256)}` : '');
      item.append(tag, detail);
      list.append(item);
    }
    history.append(summary, list);
    box.append(history);
  }
}

export function renderReceiptFeed(feed) {
  const tbody = el('receipt-rows');
  const rows = (feed.attempts || []).slice(-40).reverse();
  tbody.replaceChildren(...rows.map((row) => {
    const tr = document.createElement('tr');
    tr.append(rowCell(`#${row.seq}`));
    tr.append(rowCell(row.request_id, true));
    const outcomeCell = document.createElement('td');
    const badge = document.createElement('span');
    badge.className = badgeClass(row.outcome);
    badge.textContent = OUTCOME_TEXT[row.outcome] || row.outcome;
    outcomeCell.append(badge);
    tr.append(outcomeCell);
    tr.append(rowCell((row.slot_id || '').slice(0, 10), true));
    tr.append(rowCell(`${row.offset ?? '—'}·${row.length ?? '—'}${row.sha256 ? ' ' + shortHash(row.sha256) : ''}`, true));
    return tr;
  }));
  if (!rows.length) {
    const tr = document.createElement('tr');
    const cell = document.createElement('td');
    cell.colSpan = 5;
    cell.textContent = '尚无写入凭证尝试。';
    tr.append(cell);
    tbody.append(tr);
  }
}

export function bindReceipts() {
  el('receipt-query').addEventListener('submit', async (event) => {
    event.preventDefault();
    const input = el('receipt-query').elements.namedItem('request_id');
    const key = String(input.value || '').trim();
    if (!key) return;
    const box = el('receipt-result');
    box.innerHTML = '<p class="subtle">正在查询凭证…</p>';
    try {
      const view = await request(`receipts/${encodeURIComponent(key)}`);
      renderReceipt(view);
    } catch (error) {
      box.replaceChildren();
      const p = document.createElement('p');
      p.className = 'receipt-error';
      p.textContent = error.status === 404
        ? `没有标识「${key}」的有效凭证：该请求可能未完整送达或从未被接纳。`
        : error.message;
      box.append(p);
    }
  });
  el('receipt-recent').addEventListener('click', async () => {
    try {
      renderReceiptFeed(await request('receipts'));
    } catch (error) {
      renderReceiptFeed({ attempts: [] });
    }
  });
  request('receipts').then(renderReceiptFeed).catch(() => {});
}
