# app/bridge.py
import asyncio
from typing import Optional, Callable, Awaitable, List, Dict, Any
import discord

_bot: Optional[discord.Client] = None
_loop: Optional[asyncio.AbstractEventLoop] = None

# neue Signatur: send_fn(channel, embed_dict, options, meta) -> Message
_send_fn: Optional[Callable[[discord.abc.Messageable, Dict[str, Any], List[str], Optional[Dict[str, Any]]], Awaitable[discord.Message]]] = None

def attach_embed(
    bot: discord.Client,
    send_fn: Callable[[discord.abc.Messageable, Dict[str, Any], List[str], Optional[Dict[str, Any]]], Awaitable[discord.Message]]
):
    global _bot, _loop, _send_fn
    _bot = bot
    _loop = bot.loop
    _send_fn = send_fn

def is_attached() -> bool:
    return _bot is not None and _loop is not None and _send_fn is not None

def schedule_send_embed_with_options(
    channel_id: int,
    embed_dict: Dict[str, Any],
    options: List[str],
    meta: Optional[Dict[str, Any]] = None
):
    if not is_attached():
        raise RuntimeError("Bot/function not attached")
    async def _call():
        chan = _bot.get_channel(channel_id) or await _bot.fetch_channel(channel_id)  # type: ignore
        await _send_fn(chan, embed_dict, options, meta)  # <— META WIRD ÜBERGEBEN
    return asyncio.run_coroutine_threadsafe(_call(), _loop)