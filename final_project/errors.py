class ModelError(Exception):
    pass


class DatabaseBusyError(Exception):
    pass


class TemporaryModerationError(Exception):
    pass


class PermanentModerationError(Exception):
    pass


class ModelBusyError(Exception):
    pass


class UserNotFoundError(Exception):
    pass
