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
  const labels = result.attempts.map(a => `第 ${a.attempt} 次 · ${pools[a.pool]} ${a.epoch} 代 · ${phases[a.outcome] || '尚无结果'}`);
  const children = [node('strong', `#${id} · ${phases[result.job.state]}`), ...labels.map(x => node('div', x))];
  if (result.dependencies && result.dependencies.length) {
    const summary = result.dependencies.map(d => `#${d.id} ${phases[d.state] || d.state}`).join('；');
    children.push(node('div', `前置请求：${summary}`));
    const block = result.dependency_block || {};
    if (block.reason) children.push(node('div', block.reason,
      block.code === 'dependency_failed' ? 'block-reason blocked' : 'block-reason waiting'));
  }
  el('detail').replaceChildren(...children);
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
  const raw = String(data.depends_on || '').trim();
  delete data.depends_on;
  if (raw) {
    const refs = raw.split(/[,，\s]+/).filter(Boolean).map(Number);
    if (refs.some(n => !Number.isInteger(n) || n <= 0)) {
      throw new Error('前置接收号必须是逗号分隔的正整数');
    }
    data.depends_on = refs;
  }
  const receipt = await call('/api/intake', data);
  status(`${receipt.replay ? '找到原回执' : '已登记'} #${receipt.id}${receipt.replay ? '' : '（依赖在领取前校验）'}`);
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
run(async () => { await refresh(); await audit(); status('已连接服务'); })();
