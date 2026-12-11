"""API error carrying an HTTP status and a stable machine code."""


class ApiError(Exception):
    def __init__(self, status, code, message, details=None):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.details = details

    def to_dict(self):
        err = {"code": self.code, "message": self.message}
        if self.details:
            err["details"] = self.details
        return {"error": err}


def bad_request(message, code="invalid_request"):
    return ApiError(400, code, message)


def not_found(message, code="not_found"):
    return ApiError(404, code, message)


def conflict(message, code="conflict"):
    return ApiError(409, code, message)


def precondition_failed(message, code="precondition_failed"):
    return ApiError(412, code, message)


def invalidated(message):
    return ApiError(409, "shutdown_invalidated", message)
