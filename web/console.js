import {bands, pools, phases, el, node, table, button} from './widgets.js';

async function call(path, data) {
  const response = await fetch(path, data === undefined ? {} : {
    method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify(data)
  });
  const result = await response.json();
  if (!response.ok) throw Object.assign(new Error(result.message || '请求无法完成'), result);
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
  el('detail').replaceChildren(node('strong', `#${id} · ${phases[result.job.state]}`), ...labels.map(x => node('div',x)));
}
async function refresh() {
  const {routes, counts, head, recent, transfers, groups} = await call('/api/state');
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
  el('group-list').replaceChildren(table(['条带组','候选','前缀','结果'], (groups || []).map(g => [
    g.bands.map(row => bands[row.band]).join(' + '),
    pools[g.target],
    g.fence,
    g.activated ? groupResult(g) : pending(g)
  ])));
}
function pending(g) {
  const cell = node('div', undefined, 'group-actions');
  cell.append(node('span', g.phase === 'mixed' ? '一条带已被其他交接移走，整组不会生效' : '待核对放行', 'note'),
               button('核对并放行', run(() => release(g.id))));
  return cell;
}
const bandsOf = band => bands[band] || band;
function groupResult(g) {
  if (g.phase === 'new') return `整组已生效 · 卷 ${g.volume}`;
  if (g.phase === 'mixed') return '整组未生效：条带线路不一致';
  return '整组未生效：仍为原线路';
}
async function release(id) {
  try {
    const result = await call(`/api/groups/${id}/activate`, {});
    status(result.phase === 'new' ? `整组 ${result.bands.length} 条已放行至${pools[result.target]}第 ${result.bands[0].landed} 代`
      : '整组未生效');
  } catch (error) {
    const bands = error.bands ? error.bands.map(b => bandsOf(b)).join('、') : '';
    status(error.message + (bands ? `（受影响：${bands}）` : ''), true);
  }
  await refresh();
  await audit();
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
el('group').addEventListener('submit', event => {
  event.preventDefault();
  const chosen = new FormData(event.target).getAll('bands');
  const target = el('group').elements.namedItem('target').value;
  run(async () => {
    if (chosen.length < 2) throw new Error('请选择两条或三条条带');
    const receipt = await call('/api/groups', {bands:chosen, target});
    status(`已固定整组前缀 #${receipt.fence}，核对通过后可放行 ${receipt.bands.map(row => bandsOf(row.band)).join('、')}`);
    await refresh();
  })();
});
el('group-release').addEventListener('click', run(async () => {
  const {bands, target} = el('group').elements;
  const chosen = [...bands].filter(box => box.checked).map(box => box.value);
  if (chosen.length < 2) throw new Error('请选择两条或三条条带');
  const receipt = await call('/api/groups', {bands:chosen, target:target.value});
  const result = await call(`/api/groups/${receipt.id}/activate`, {});
  status(`已放行 ${result.bands.map(row => bandsOf(row.band)).join('、')} 至${pools[result.target]}`);
  await refresh();
  await audit();
}));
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
run(async () => { await refresh(); await audit(); status('已连接服务'); })();
