class Fault(Exception):
    def __init__(self, status, code, message, details=None):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.details = details

    def wire(self):
        result = {'code': self.code, 'message': self.message}
        if self.details:
            result['details'] = self.details
        return result
