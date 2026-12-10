export const bands = {silt:'浅滩', shoal:'沙洲', shelf:'礁脊'};
export const pools = {reed:'苇口', mist:'岚口'};
export const phases = {ready:'待领取', leased:'已发放', done:'已完成', failed:'已终止', defer:'暂缓'};
export const kinds = {ordinary:'普通整理', repair:'热索引补修'};
export const el = id => document.getElementById(id);
export function node(tag, text, style) {
  const result = document.createElement(tag);
  if (text !== undefined) result.textContent = text;
  if (style) result.className = style;
  return result;
}
export function table(headings, data) {
  const result = node('table');
  const titles = result.createTHead().insertRow();
  for (const heading of headings) titles.append(node('th', heading));
  const body = result.createTBody();
  for (const row of data) {
    const record = body.insertRow();
    for (const cell of row) {
      const target = record.insertCell();
      if (cell instanceof Node) target.append(cell);
      else target.textContent = cell;
    }
  }
  if (!data.length) {
    const empty = body.insertRow().insertCell();
    empty.colSpan = headings.length;
    empty.textContent = '暂无记录';
  }
  return result;
}
export function button(text, action) {
  const item = node('button', text, 'quiet');
  item.type = 'button';
  item.addEventListener('click', action);
  return item;
}
