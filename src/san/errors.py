"""API error carrying an HTTP status and a stable machine code."""


class ApiError(Exception):
    def __init__(self, status, code, message):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message

    def to_dict(self):
        return {"error": {"code": self.code, "message": self.message}}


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
