"""Redis only carries wakeups. The journal is the replay authority."""
import os
import socket

from .config import POOLS


def command(*args, timeout):
    data = [str(arg).encode() for arg in args]
    wire = f'*{len(data)}\r\n'.encode() + b''.join(
        f'${len(word)}\r\n'.encode() + word + b'\r\n' for word in data)
    with socket.create_connection((os.environ.get('BELL_HOST', 'bell'), 6379), timeout=timeout) as connection:
        connection.sendall(wire)
        with connection.makefile('rb') as stream:
            answer = stream.readline()
            if not answer or answer.startswith(b'-'):
                raise OSError('redis response')


def ring():
    if os.environ.get('BELL_DISABLED'):
        return
    # One latest marker per pool bounds independent notification memory.
    script = "for _,k in ipairs(KEYS) do redis.call('LPUSH',k,'1'); redis.call('LTRIM',k,0,0) end; return 1"
    try:
        command('EVAL', script, len(POOLS), *(f'bracket:wake:{p}' for p in POOLS), timeout=.08)
    except OSError:
        pass


def wait(pool):
    if os.environ.get('BELL_DISABLED'):
        raise OSError('bell disabled')
    command('BLPOP', f'bracket:wake:{pool}', .20, timeout=.26)
