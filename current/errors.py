class Fault(Exception):
    def __init__(self, status, code, message, details=None):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.details = details or {}

    def wire(self):
        return {'code': self.code, 'message': self.message} | self.details
