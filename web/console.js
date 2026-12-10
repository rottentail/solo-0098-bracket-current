import {bands, pools, phases, phaseOf, el, node, table, button} from './widgets.js';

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
  const nodes = [node('strong', `#${id} · ${phaseOf(result.job.state)}`), ...labels.map(x => node('div', x))];
  if (result.lineage && result.lineage.depth > 0) {
    const chain = result.lineage.ancestors.map(a => `#${a.id}（${phaseOf(a.state)}，操作号 ${a.via_op}）`).join(' → ');
    nodes.push(node('div', `祖先链：${chain} → 本请求（根 #${result.lineage.root}）`));
  }
  if (result.redispatches && result.redispatches.length) {
    for (const rd of result.redispatches) {
      nodes.push(node('div', `重派操作 ${rd.op} → 派生 #${rd.derived} · 修订项 ${rd.item}`));
    }
  }
  el('detail').replaceChildren(...nodes);
}
async function refresh() {
  const {routes, counts, head, recent, transfers, redispatches} = await call('/api/state');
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
  el('recent').replaceChildren(table(['接收号','条带','索引片段','状态','来源'], recent.map(j => [
    button(`#${j.seq}`,run(() => detail(j.seq))), bands[j.band], j.item, phaseOf(j.state),
    j.parent ? `重派自 #${j.parent}` : '登记'
  ])));
  el('redispatch-list').replaceChildren(table(['操作号','原失败','派生请求','修订处理项','事件'],
    (redispatches || []).map(r => [r.op, button(`#${r.origin}`, run(() => detail(r.origin))),
      button(`#${r.derived}`, run(() => detail(r.derived))), r.item, r.event])));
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
form('redispatch', async data => {
  const receipt = await call('/api/redispatch', data);
  status(`${receipt.replay ? '操作号重投，返回原派生请求' : '已从终止记录重派'} #${receipt.id}（原失败 #${receipt.origin}）`);
  await detail(receipt.id);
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
run(async () => { await refresh(); await audit(); status('已连接服务'); })();
