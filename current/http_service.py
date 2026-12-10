import json
import logging
import select
import socket
import sqlite3
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qsl, urlsplit

from . import static
from .config import PORT
from .errors import ClientGone, Fault

MAX_BODY = 8192


def serve(action, desk):
    class Handler(BaseHTTPRequestHandler):
        def send(self, status, media, body):
            self.send_response(status)
            self.send_header('Content-Type', media)
            self.send_header('Cache-Control', 'no-store')
            self.send_header('X-Content-Type-Options', 'nosniff')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def read_body(self):
            try:
                size = int(self.headers.get('Content-Length', '0'))
                if not 0 <= size <= MAX_BODY:
                    raise Fault(413, 'body_too_large', '请求内容过长')
                data = json.loads(self.rfile.read(size)) if size else {}
                if not isinstance(data, dict):
                    raise ValueError
                return data
            except (ValueError, UnicodeError):
                raise Fault(400, 'invalid_body', '请求必须是有效的 JSON 对象') from None

        def alive(self):
            """等待式领取期间探测客户端是否仍然连接；断开则不再为其发放。"""
            try:
                readable, _, _ = select.select([self.request], [], [], 0)
                return not readable or bool(self.request.recv(1, socket.MSG_PEEK))
            except OSError:
                return False

        def respond(self):
            request = urlsplit(self.path)
            status = 200
            try:
                if request.path == '/health' and self.command == 'GET':
                    result = {'status':'ok'}
                else:
                    asset = static.load(request.path) if desk and self.command == 'GET' else None
                    if asset:
                        self.send(200, *asset)
                        return
                    body = self.read_body() if self.command == 'POST' else {}
                    result = action(self.command, request.path, dict(parse_qsl(request.query)), body, self.alive)
            except ClientGone:
                return
            except Fault as fault:
                status, result = fault.status, fault.wire()
            except sqlite3.OperationalError as error:
                logging.exception('持久服务错误')
                status, result = 503, {'code':'storage_busy', 'message':'持久服务暂不可用'}
            except (BrokenPipeError, ConnectionResetError, TimeoutError):
                return
            try:
                self.send(status, 'application/json; charset=utf-8', json.dumps(result, ensure_ascii=False).encode())
            except (BrokenPipeError, ConnectionResetError, TimeoutError):
                pass

        do_GET = do_POST = respond

        def setup(self):
            self.request.settimeout(5)
            super().setup()

        def log_message(self, *_args):
            pass

    class Server(ThreadingHTTPServer):
        request_queue_size = 128

    with Server(('', PORT), Handler) as server:
        server.serve_forever()
