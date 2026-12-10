"""Parse the rollout request: two target versions plus the band layout to
restore afterwards.

Accepted shape (JSON on stdin or passed as a file):

    {
      "reed_version": "reed-2.0.0",
      "mist_version": "mist-2.0.0",
      "layout": {"silt": "mist", "shoal": "reed", "shelf": "mist"}
    }

``layout`` is what the operator wants after the rollout; it is not assumed to
match the layout before it. Bands may also be given as a list of
``{"band": ..., "pool": ...}`` entries.
"""
import json

from current.config import BANDS, POOLS
from current.errors import Fault


class Plan(Fault):
    def __init__(self, message):
        super().__init__(400, 'invalid_plan', message)


def _text(value, field):
    if not isinstance(value, str) or not value.strip():
        raise Plan(f'{field} 必须为非空字符串')
    return value.strip()


def _layout(raw):
    if isinstance(raw, list):
        pairs = [(entry.get('band'), entry.get('pool')) for entry in raw]
    elif isinstance(raw, dict):
        pairs = list(raw.items())
    else:
        raise Plan('layout 必须是条带到线路的映射或列表')
    layout = {}
    for band, pool in pairs:
        if band not in BANDS:
            raise Plan(f'未知条带 {band!r}，只允许 {", ".join(BANDS)}')
        if pool not in POOLS:
            raise Plan(f'条带 {band} 的目标线路 {pool!r} 无效，只允许 {", ".join(POOLS)}')
        if band in layout:
            raise Plan(f'条带 {band} 在 layout 中重复')
        layout[band] = pool
    missing = [band for band in BANDS if band not in layout]
    if missing:
        raise Plan(f'layout 缺条带 {", ".join(missing)}；换版后每个条带都必须归属一条线路')
    return layout


def parse(document):
    if not isinstance(document, dict):
        raise Plan('换版请求必须是 JSON 对象')
    reed = _text(document.get('reed_version'), 'reed_version')
    mist = _text(document.get('mist_version'), 'mist_version')
    if reed == mist:
        raise Plan('两侧目标版本必须不同，否则无法核对是否换到新版本')
    if 'layout' not in document:
        raise Plan('缺少 layout（换版后要求恢复的条带分布）')
    return {'reed_version': reed, 'mist_version': mist,
            'layout': _layout(document['layout'])}


def load(text):
    try:
        document = json.loads(text)
    except ValueError:
        raise Plan('换版请求不是有效 JSON') from None
    return parse(document)
