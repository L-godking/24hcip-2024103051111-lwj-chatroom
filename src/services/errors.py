"""Business exception definitions: the view layer maps these to HTTP status codes and messages."""


class AppError(Exception):
    """Base class for business exceptions."""


class ValidationError(AppError):
    """Parameter validation failed (400)."""


class NicknameTaken(AppError):
    """Nickname is taken or a login is in progress (409)."""


class NotLoggedIn(AppError):
    """Not logged in or session expired (401)."""


class SpamLimited(AppError):
    """Duplicate content hit the rate limit (429)."""

    def __init__(self, remaining_seconds: int):
        self.remaining_seconds = max(1, int(remaining_seconds))
        super().__init__("请勿在 120 秒内重复发送相同内容")


class StorageUnavailable(AppError):
    """Storage unavailable (503)."""