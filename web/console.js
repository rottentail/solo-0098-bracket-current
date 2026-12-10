import {bands, pools, phases, el, node, table, button} from './widgets.js';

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
  const clock = ms => new Date(ms).toLocaleTimeString('zh-CN', {hour12:false});
  const labels = result.attempts.map(a => `第 ${a.attempt} 次 · ${pools[a.pool]} ${a.epoch} 代 · 初次 ${a.initial_ms ?? '—'}ms · 截止 ${clock(a.deadline)} · ${phases[a.outcome] || '尚无结果'}`);
  const renewLabels = (result.renewals || []).map(r => `续期第 ${r.seq} 次 · +${r.extend_ms}ms · 新截止 ${clock(r.after_deadline)} · 操作 ${r.op_id}`);
  el('detail').replaceChildren(
    node('strong', `#${id} · ${phases[result.job.state]} · ${result.lease_live ? '凭据有效' : '无有效凭据'}`),
    ...labels.map(x => node('div',x)),
    ...renewLabels.map(x => node('div', x))
  );
}
async function refresh() {
  const {routes, counts, head, recent, transfers} = await call('/api/state');
  el('head').textContent = head;
  el('route-list').replaceChildren(...routes.map(route => {
    const card = node('div', undefined, 'route');
    card.dataset.pool = route.pool;
    const countsForBand = Object.entries(phases).slice(0,4).map(([phase,label]) => {
      const count = counts.find(item => item.band === route.band && item.state === phase);
      return `${label} ${count?.total || 0}`;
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
    for (const field of ['delay_ms', 'lease_ms', 'extend_ms']) if (field in data) data[field] = Number(data[field]);
    for (const field of ['renew_key', 'token']) if (data[field] === '') delete data[field];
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
  const renewForm = el('renew');
  renewForm.elements.namedItem('token').value = lease.token;
  if (!renewForm.elements.namedItem('renew_key').value) {
    renewForm.elements.namedItem('renew_key').value = `renew-${lease.id}-a${lease.attempt}-${Date.now().toString(36)}`;
  }
  el('last-lease').textContent = `#${lease.id} · ${lease.item} · ${pools[lease.pool]}第 ${lease.epoch} 代 · 截止 ${new Date(lease.deadline).toLocaleTimeString('zh-CN', {hour12:false})}`;
  status(`已从${pools[lease.pool]}领取 #${lease.id}`);
});
form('renew', async data => {
  const receipt = await call('/api/renew', data);
  el('last-renew').textContent = `#${receipt.id} · 第 ${receipt.sequence} 次续期 · 新截止 ${new Date(receipt.deadline).toLocaleTimeString('zh-CN', {hour12:false})} · 累计 +${receipt.renewed_ms}/${receipt.cap_extend_ms}ms${receipt.replay ? ' · 重放原结果' : ''}`;
  status(`${receipt.replay ? '重投命中同一续期操作' : '续期已登记'} #${receipt.id} · 新截止 ${receipt.deadline}`);
  if (!receipt.replay) {
    // 下一次续期是新操作：轮换操作键；失败重投时键保持不变以命中幂等回执。
    el('renew').elements.namedItem('renew_key').value = `renew-${receipt.id}-a${receipt.attempt}-${Date.now().toString(36)}`;
  }
});
form('settle', async data => {
  const receipt = await call('/api/settle', data);
  status(`${receipt.replay ? '找到原结果' : '已登记结果'} #${receipt.id} · ${phases[receipt.outcome]}`);
});
run(async () => { await refresh(); await audit(); status('已连接服务'); })();
