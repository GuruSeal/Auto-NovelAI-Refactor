"""NovelAI 请求重试: 生图与导演工具共用的唯一实现。

此前 generate_images.py 与 director_tools.py 各写了一份 _generate_with_retry,
且导演工具那份在非 429 分支缺少 check_stop() (停止请求要等睡满才生效)。

行为 (与原 genrate_images 版本一致, 作为唯一真源):
- 429 且开启 "429 自动重试" 配置: 无上限重试 (每次等待 5 秒)
- 其余错误: 最多重试 max_retries 次 (每次等待 5 秒), 仍失败则抛出异常
- 任一点检测到停止信号: 立即抛 StopGeneration, 不再等待/重试
"""

from __future__ import annotations

from typing import Any, Callable

from utils.config import env
from utils.errors import NovelAIAPIError
from utils.helpers import StopGeneration, check_stop, sleep_for_cool
from utils.logger import logger

# 连接层中断的特征 (TLS 握手/读写被打断、连接被重置、代理掐断长连接)。
# 这类错误与请求内容无关, 换非流式重发通常就能过。
_CONN_DROP_HINTS = (
    "SSLError",
    "SSLEOFError",
    "EOF occurred",
    "ConnectionError",
    "Connection aborted",
    "Connection reset",
    "RemoteDisconnected",
    "ChunkedEncodingError",
    "IncompleteRead",
    "ProtocolError",
    "ProxyError",
    "ReadTimeout",
)


def _is_conn_drop(exc: Exception) -> bool:
    """是不是连接层中断 (而不是 4xx/5xx 这种"服务端明确答复")。

    流式 SSE 是一条从出图到结束都不放的长连接, 本地代理/中间设备最容易在这里
    掐断: 表现为 `SSLEOFError: EOF occurred in violation of protocol`。
    """
    text = f"{type(exc).__name__}: {exc}".lower()
    return any(h.lower() in text for h in _CONN_DROP_HINTS)


def generate_with_retry(
    generator: Any,
    json_data: dict,
    desc: str,
    max_retries: int = 3,
    log_scope: str = "生成重试失败",
    on_frame: Callable[[dict], None] | None = None,
) -> Any:
    """发送一次生成请求并自动重试; 返回 generator.generate() 的结果。

    log_scope 只影响失败时的 debug 日志前缀 (生图 / 导演工具分别区分)。
    on_frame 透传给 generator.generate(): 有它才走流式, 每步回调一次预览帧。
    流式连接被中断时, 后续重试自动降级为非流式 (牺牲过程预览, 保住出图)。
    """
    retries = 0
    while True:
        if check_stop():
            raise StopGeneration("已停止生成")
        try:
            data = generator.generate(json_data, on_frame=on_frame) if on_frame else generator.generate(json_data)
            if not data:
                raise NovelAIAPIError("NovelAI 未返回图片数据")
            return data
        except StopGeneration:
            raise
        except Exception as e:
            # 捕获所有异常 (含 requests 连接错误/超时/NovelAIAPIError), 统一进入重试流程
            is_429 = "429" in str(e)
            if is_429 and getattr(env, "retry_429", False):
                retries += 1
                logger.warning(f"[{desc}] 429 限流, 等待 5 秒后自动重试 (第 {retries} 次): {e}")
                if check_stop():
                    raise StopGeneration("已停止生成")
                sleep_for_cool(5)
                continue
            # 流式长连接被代理/中间设备掐断 (SSLEOFError 之类): 与请求内容无关,
            # 从这次重试起改走非流式端点 —— 少掉过程预览, 但能真出图。
            if on_frame is not None and _is_conn_drop(e):
                logger.warning(f"[{desc}] 流式连接中断, 本次起改为非流式重试: {type(e).__name__}")
                on_frame = None
            retries += 1
            if retries > max_retries:
                logger.error(f"[{desc}] 重试 {max_retries} 次仍失败, 跳过该图片: {e}")
                logger.opt(exception=True).debug(f"{log_scope}堆栈:")
                raise
            logger.warning(f"[{desc}] 生成失败, 等待 5 秒后重试 ({retries}/{max_retries}): {e}")
            if check_stop():
                raise StopGeneration("已停止生成")
            sleep_for_cool(5)


__all__ = ["generate_with_retry"]
