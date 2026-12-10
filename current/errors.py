class Fault(Exception):
    def __init__(self, status, code, message, payload=None):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.payload = payload

    def wire(self):
        body = {'code': self.code, 'message': self.message}
        if self.payload is not None:
            body.update(self.payload)
        return body
