class Fault(Exception):
    def __init__(self, status, code, message):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message

    def wire(self):
        return {'code': self.code, 'message': self.message}


class ClientGone(Exception):
    """等待期间客户端已断开，不再为其发放也不再响应。"""

