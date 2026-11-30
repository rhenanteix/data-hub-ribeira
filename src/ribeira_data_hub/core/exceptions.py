class RDHError(Exception):
    pass


class NotFoundError(RDHError):
    pass


class ValidationError(RDHError):
    pass


class ExternalServiceError(RDHError):
    pass
