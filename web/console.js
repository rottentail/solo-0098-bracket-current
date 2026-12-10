import {bands, pools, phases, el, node, table, button} from './widgets.js';

const wdVerdicts = {withdrawn:'已撤回', kept:'保留'};
const wdReasons = {
  unclaimed:'从未被领取承接，撤回成立',
  already_withdrawn:'已被更早的撤回撤下',
  claim_first_live:'领取先成立，原凭据与结果权保留',
  lease_expired:'旧租约已过期，保留重新领取资格',
  deferred_requeued:'曾暂缓重排，保留原有处理资格',
  terminal_done:'请求已完成',
  terminal_failed:'请求已终止',
  undertaken:'已被处理进程承接',
};

async function call(path, data) {
  const response = await fetch(path, data === undefined ? {} : {
    method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(data)
  });
  const result = await response.json();
  if (!response.ok) throw new Error(result.message || '请求无法完成');
  return result;
}
function status(text, error = false) {
  el('status').textContent = text;
  el('status').dataset.error = error;
}
function run(action) {
  return async () => {
    try { await action(); }
    catch (error) { status(error.message === 'Failed to fetch' ? '服务暂不可达' : error.message, true); }
  };
}
async function detail(id) {
  const result = await call(`/api/job/${id}`);
  const labels = result.attempts.map(a => `第 ${a.attempt} 次 · ${pools[a.pool]} ${a.epoch} 代 · ${phases[a.outcome] || '尚无结果'}`);
  const wdLabels = (result.withdrawals || []).map(w =>
    `撤回裁决 · ${wdVerdicts[w.verdict] || w.verdict}（${wdReasons[w.reason] || w.reason}）· 回执 ${w.withdrawal.slice(0, 12)}`);
  el('detail').replaceChildren(node('strong', `#${id} · ${phases[result.job.state]}`),
    ...labels.map(x => node('div', x)), ...wdLabels.map(x => node('div', x)));
}
function wdLeaseText(item) {
  const lease = item.lease;
  if (!lease) return '—';
  return `${pools[lease.pool] || lease.pool} 第${lease.epoch}代 · 尝试${lease.attempt} · ${lease.live ? '租约有效' : '租约已失效'}`;
}
function renderWithdrawal(receipt) {
  const head = node('strong',
    `撤回回执 ${receipt.id}${receipt.replay ? '（重发）' : ''} · ${receipt.sender} · ${bands[receipt.band] || receipt.band} · 闭合接收号 ${receipt.from}–${receipt.to}`);
  const summary = node('p',
    `范围 ${receipt.summary.scope} 条：撤回成立 ${receipt.summary.withdrawn} 条，领取先成立或已承接而保留 ${receipt.summary.kept} 条；裁决日志 #${receipt.journal}；${new Date(receipt.committed).toLocaleString('zh-CN', {hour12: false})}`);
  const rows = receipt.items.map(item => {
    const verdict = node('span', wdVerdicts[item.verdict] || item.verdict);
    verdict.className = 'wd-verdict ' + (item.verdict === 'withdrawn' ? 'wd-is-withdrawn' : 'wd-is-kept');
    return [
      `#${item.seq}`,
      `${item.key || ''} ${item.item || ''}`.trim(),
      verdict,
      wdReasons[item.reason] || item.reason,
      phases[item.state] || item.state,
      wdLeaseText(item),
      item.outcome ? `${phases[item.outcome] || item.outcome}（事件 #${item.result_event || '—'}）` : '—',
    ];
  });
  el('withdraw-receipt').replaceChildren(head, summary,
    table(['接收号', '键 / 索引片段', '裁决', '可说明原因', '当前状态', '领取凭据快照', '结果'], rows));
}
async function loadWithdrawal(id) {
  const receipt = await call(`/api/withdrawals/${id}`);
  renderWithdrawal(receipt);
  status(`已取回回执 ${id}：撤回 ${receipt.summary.withdrawn} 条，保留 ${receipt.summary.kept} 条`);
}
async function refresh() {
  const {routes, counts, head, recent, transfers} = await call('/api/state');
  el('head').textContent = head;
  el('route-list').replaceChildren(...routes.map(route => {
    const card = node('div', undefined, 'route');
    card.dataset.pool = route.pool;
    const phaseOrder = ['ready', 'leased', 'done', 'failed', 'withdrawn'];
    const countsForBand = phaseOrder.map(phase => {
      const count = counts.find(item => item.band === route.band && item.state === phase);
      return `${phases[phase]} ${count?.total || 0}`;
    });
    card.append(node('h2', bands[route.band]), node('strong', pools[route.pool]), node('span', `第 ${route.epoch} 代`, 'pill'), node('p', countsForBand.join(' / '), 'numbers'));
    return card;
  }));
  el('crossings').replaceChildren(table(['条带','方向','前缀','状态'], transfers.map(t => [bands[t.band], `${pools[t.origin]} → ${pools[t.target]}`, t.fence,
    t.activated ? '已切换' : button('确认切换', run(async () => {
      await call(`/api/crossings/${t.id}/activate`, {});
      await refresh();
      await audit();
      status('新租约发放线路已切换');
    }))])));
  el('recent').replaceChildren(table(['接收号','条带','索引片段','状态'], recent.map(j => [button(`#${j.seq}`,run(() => detail(j.seq))), bands[j.band], j.item, phases[j.state]])));
  el('withdraw-recent').replaceChildren(table(['回执','发布者','条带','闭合区间','裁决汇总','时间'],
    (data.withdrawals || []).map(w => [
      button(w.id.slice(0, 10), run(() => loadWithdrawal(w.id))),
      w.sender, bands[w.band] || w.band, `${w.lo}–${w.hi}`,
      `撤 ${w.withdrawn_count} / 留 ${w.kept_count}`,
      new Date(w.settled).toLocaleTimeString('zh-CN', {hour12: false}),
    ])));
}
async function audit() {
  const {fence, accepted, finished, pools:proofs} = await call('/api/reconcile');
  el('audit-summary').textContent = `固定前缀 #${fence} · 接收 ${accepted} · 终态 ${finished}`;
  el('witnesses').replaceChildren(...proofs.map(proof => {
    const card = node('div', undefined, 'witness');
    const label = proof.matched ? '已核对' : {offline:'不可达', behind:'复制落后', ready:'摘要或计数不一致'}[proof.status];
    card.append(node('strong', `${pools[proof.pool]} · ${label}`));
    if (proof.volume) card.append(node('span', `卷 ${proof.volume} · 已落至 #${proof.head}`));
    return card;
  }));
}
function form(id, action) {
  el(id).addEventListener('submit', event => {
    event.preventDefault();
    const data = Object.fromEntries(new FormData(event.target));
    for (const field of ['delay_ms','lease_ms']) if (field in data) data[field] = Number(data[field]);
    run(async () => { await action(data); await refresh(); })();
  });
}
el('refresh').addEventListener('click', run(async () => { await refresh(); await audit(); status('已刷新'); }));
el('audit-now').addEventListener('click', run(audit));
form('cross', async data => {
  const receipt = await call('/api/crossings', data);
  status(`已固定前缀 #${receipt.fence}，候选核对通过后可确认切换`);
});
form('submit', async data => {
  const receipt = await call('/api/intake', data);
  status(`${receipt.replay ? '找到原回执' : '已登记'} #${receipt.id}`);
  if (!receipt.replay) el('submit').elements.namedItem('key').value = '';
});
form('claim', async data => {
  const {lease} = await call('/api/claim', data);
  if (!lease) { status('当前没有可领取的请求'); return; }
  el('settle').elements.namedItem('token').value = lease.token;
  el('last-lease').textContent = `#${lease.id} · ${lease.item} · ${pools[lease.pool]}第 ${lease.epoch} 代`;
  status(`已从${pools[lease.pool]}领取 #${lease.id}`);
});
form('settle', async data => {
  const receipt = await call('/api/settle', data);
  status(`${receipt.replay ? '找到原结果' : '已登记结果'} #${receipt.id} · ${phases[receipt.outcome]}`);
});
form('withdraw-form', async data => {
  const payload = {sender: data.sender, band: data.band, from: Number(data.from), to: Number(data.to)};
  if (data.key) payload.key = data.key;
  if (data.reason) payload.reason = data.reason;
  const receipt = await call('/api/withdrawals', payload);
  renderWithdrawal(receipt);
  status(`撤回${receipt.replay ? '回执重发' : '完成'}：${receipt.summary.withdrawn} 条已撤回，${receipt.summary.kept} 条保留 · 回执 ${receipt.id}`);
});
run(async () => { await refresh(); await audit(); status('已连接服务'); })();
