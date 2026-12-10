import re

from .errors import Fault


def label(value, field):
    if not isinstance(value, str) or not re.fullmatch(r'[a-zA-Z0-9_.-]{1,80}', value):
        raise Fault(400, 'invalid_label', f'{field} 必须为 1 至 80 位字母、数字或连接符')
    return value


def integer(value, field, low, high):
    if type(value) is not int or not low <= value <= high:
        raise Fault(400, 'invalid_number', f'{field} 超出允许范围')
    return value


def query_integer(value, field, low, high):
    try:
        number = int(value)
    except (ValueError, TypeError):
        raise Fault(400, 'invalid_number', f'{field} 必须为整数') from None
    return integer(number, field, low, high)


def choice(value, field, options):
    if value not in options:
        raise Fault(400, 'invalid_choice', f'{field} 的取值无效')
    return value


def selections(value, field, options, low, high):
    if not isinstance(value, list) or not low <= len(value) <= high:
        raise Fault(400, 'invalid_selection', f'{field} 必须选择 {low} 至 {high} 条')
    if len(set(value)) != len(value):
        raise Fault(400, 'invalid_selection', f'{field} 不能重复选择')
    if any(not isinstance(item, str) or item not in options for item in value):
        raise Fault(400, 'invalid_selection', f'{field} 的取值无效')
    return sorted(value, key=options.index)
