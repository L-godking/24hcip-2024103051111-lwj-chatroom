"""业务异常定义：视图层据此映射 HTTP 状态码与提示文案。"""


class AppError(Exception):
    """业务异常基类。"""


class ValidationError(AppError):
    """参数校验失败（400）。"""


class NicknameTaken(AppError):
    """昵称被占用或正在登录（409）。"""


class NotLoggedIn(AppError):
    """未登录或会话过期（401）。"""


class SpamLimited(AppError):
    """重复内容触发限流（429）。"""

    def __init__(self, remaining_seconds: int):
        self.remaining_seconds = max(1, int(remaining_seconds))
        super().__init__("请勿在 120 秒内重复发送相同内容")


class StorageUnavailable(AppError):
    """存储不可用（503）。"""