#!/usr/bin/env python3
"""
Telegram downloader bot for Mohamed.

Send the bot any social-media link (TikTok, YouTube, Instagram, Facebook,
X, SoundCloud, ...) and it downloads the media and sends it back.
Features:
  - Quality choice: inline buttons for every available height + audio only.
  - Audio only: best audio stream, or cobalt audio mode as fallback.
  - Direct video links (.mp4/.mov/.webm/.mkv or video/* content-type)
    are downloaded straight, no resolve step.
  - TikTok links download immediately, no watermark (tikwm).

Backends (already running, free):
  - yt-dlp servers: Railway first, then Render.
      POST /resolve {url}        -> {title, thumbnail, formats:[...]} | {error}
      POST /merge   {url,height} -> {job_id, ...}
      GET  /job/<id>             -> {status, file_url, title, height, filesize}
  - cobalt server: POST {url, videoQuality} -> {status, url} | {status:"picker", picker:[...]}
                   POST {url, downloadMode:"audio"} -> {status, url}
  - TikTok: tikwm API first for a no-watermark copy.

Telegram bots can only send files up to 50 MB, so anything bigger is
returned as a direct download link instead.

Env vars:
  BOT_TOKEN    (required) token from @BotFather
  WEBHOOK_URL  public base URL of this service (Render sets
               RENDER_EXTERNAL_URL automatically; either works)
  PORT         port to listen on in webhook mode (Render sets it)
If no webhook URL is available the bot falls back to polling (local test).
"""

import asyncio
import os
import re
import tempfile
import time
from urllib.parse import unquote, urlparse

import httpx
from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Message, Update
from telegram.constants import ChatAction
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

# ---------------------------------------------------------------- config ---

BOT_TOKEN = os.environ.get("BOT_TOKEN", "").strip()
WEBHOOK_URL = (
    os.environ.get("WEBHOOK_URL") or os.environ.get("RENDER_EXTERNAL_URL") or ""
).strip().rstrip("/")
PORT = int(os.environ.get("PORT", "10000"))

YTDLP_SERVERS = [
    "https://musllim-ytdlp-production.up.railway.app",  # try first
    "https://musllim-ytdlp.onrender.com",
]
COBALT_URL = "https://musllim-cobalt.onrender.com/"
TIKWM_API = "https://www.tikwm.com/api/"

MAX_SEND_BYTES = 49 * 1024 * 1024  # stay safely under Telegram's 50 MB bot limit
URL_RE = re.compile(r"https?://[^\s<>\"']+")
DIRECT_VIDEO_EXTS = (".mp4", ".mov", ".webm", ".mkv")
SESSION_TTL = 30 * 60  # quality-choice sessions expire after 30 minutes
MAX_QUALITY_BUTTONS = 6

# One download per user at a time, so the free backends are not overloaded.
# The lock covers actual downloading only, not waiting for a button tap.
_busy_users: set[int] = set()

# Pending quality choices: chat_id -> {url, base, formats, title, ts}
_sessions: dict[int, dict] = {}

# ------------------------------------------------------------- Arabic text -

TXT_START = (
    "أهلاً بيك 👋\n"
    "ابعتلي أي لينك من السوشيال ميديا — تيك توك، يوتيوب، انستجرام، "
    "فيسبوك، إكس، وغيرهم — وأنا أنزّلهولك على طول 🎬\n\n"
    "هتختار الجودة بنفسك من أزرار هتظهرلك، وفيه اختيار «🎵 صوت بس» "
    "لو عايز الصوت لوحده. ولو معاك لينك فيديو مباشر (mp4 وكده) "
    "ابعته وهينزّل على طول من غير لف.\n\n"
    "ملحوظة: أول طلب بعد فترة سكون ممكن ياخد وقت شوية عشان السيرفرات "
    "المجانية بتنام، فاستنى عليّا حبة 😴"
)
TXT_HINT = "ابعتلي لينك فيديو أو صوت من أي منصة وأنا أنزّلهولك 🎬"
TXT_BUSY = "استنى عليّا، أنا شغال على اللينك اللي قبله دلوقتي ⏳"
TXT_DOWNLOADING = "⏳ بنزّل..."
TXT_MERGING = "⏳ الفيديو محتاج دمج صوت وصورة، استنى عليّا شوية..."
TXT_CHOOSE = "اختار الجودة اللي عايزها 👇"
TXT_STALE = "اللينك ده قديم، ابعته تاني 🔄"
TXT_NO_AUDIO = "معرفتش أطلع نسخة صوت بس من اللينك ده 😔 جرّب جودة فيديو أو لينك تاني."
TXT_TOO_BIG = (
    "الفيديو أكبر من 50 ميجا، وتيليجرام مش بيسمح للبوتات تبعت أكبر من كده.\n"
    "نزّله من اللينك ده مباشرة 👇\n{url}"
)
TXT_FAILED = (
    "معرفتش أنزّل اللينك ده 😔\n"
    "اتأكد إن اللينك صح وإن الفيديو عام مش خاص، وجرّب لينك تاني."
)

# ---------------------------------------------------------------- helpers --


def _is_tiktok(url: str) -> bool:
    return "tiktok.com" in url


def _fmt_size(fmt: dict) -> int | None:
    size = fmt.get("filesize")
    return int(size) if isinstance(size, (int, float)) and size > 0 else None


def _has_video(fmt: dict) -> bool:
    return (fmt.get("vcodec") or "none") != "none"


def _has_audio(fmt: dict) -> bool:
    return (fmt.get("acodec") or "none") != "none"


def _direct_video_ext(url: str) -> str | None:
    """Extension if the URL path itself points at a video file, else None."""
    path = unquote(urlparse(url).path).lower()
    for ext in DIRECT_VIDEO_EXTS:
        if path.endswith(ext):
            return ext
    return None


async def _is_direct_video(client: httpx.AsyncClient, url: str) -> str | None:
    """Return a file suffix if url is a direct video link: either the path
    ends in a video extension, or a HEAD request says content-type video/*."""
    ext = _direct_video_ext(url)
    if ext:
        return ext
    try:
        resp = await client.head(url, follow_redirects=True, timeout=15)
        ctype = (resp.headers.get("content-type") or "").split(";")[0].strip().lower()
        if ctype.startswith("video/"):
            subtype = ctype.split("/", 1)[1]
            return f".{subtype}" if subtype.isalnum() else ".mp4"
    except Exception:
        pass
    return None


async def _download_to_file(
    client: httpx.AsyncClient, url: str, suffix: str, max_bytes: int
) -> str | None:
    """Stream-download url to a temp file. Return path, or None if it
    exceeds max_bytes or fails. Caller deletes the file."""
    fd, path = tempfile.mkstemp(suffix=suffix)
    total = 0
    try:
        async with client.stream("GET", url, follow_redirects=True) as resp:
            resp.raise_for_status()
            with os.fdopen(fd, "wb") as fh:
                async for chunk in resp.aiter_bytes(256 * 1024):
                    total += len(chunk)
                    if total > max_bytes:
                        fh.close()
                        os.unlink(path)
                        return None
                    fh.write(chunk)
        return path
    except Exception:
        try:
            os.close(fd)
        except OSError:
            pass
        try:
            os.unlink(path)
        except OSError:
            pass
        return None


async def _send_media_file(message: Message, path: str, kind: str, caption: str) -> bool:
    """Send a downloaded file as video/audio/photo. True on success."""
    caption = (caption or "")[:1024]
    try:
        with open(path, "rb") as fh:
            if kind == "audio":
                await message.reply_audio(fh, caption=caption or None)
            elif kind == "photo":
                await message.reply_photo(fh, caption=caption or None)
            else:
                await message.reply_video(
                    fh, caption=caption or None, supports_streaming=True
                )
        return True
    except Exception:
        return False


async def _fetch_and_send(
    message: Message,
    client: httpx.AsyncClient,
    media_url: str,
    kind: str,
    caption: str,
    suffix: str | None = None,
) -> str:
    """Download media_url and send it. Returns 'sent', 'too_big', or 'failed'."""
    if not suffix:
        suffix = {"audio": ".mp3", "photo": ".jpg"}.get(kind, ".mp4")
    path = await _download_to_file(client, media_url, suffix, MAX_SEND_BYTES)
    if path is None:
        return "too_big"
    try:
        return "sent" if await _send_media_file(message, path, kind, caption) else "failed"
    finally:
        try:
            os.unlink(path)
        except OSError:
            pass


def _new_client() -> httpx.AsyncClient:
    return httpx.AsyncClient(
        headers={"User-Agent": "Mozilla/5.0 (compatible; MusllimDownloaderBot/1.0)"}
    )


# --------------------------------------------------------------- backends --


async def _tikwm(client: httpx.AsyncClient, url: str) -> dict | None:
    """TikTok no-watermark via tikwm. Returns {play, title} or None."""
    try:
        resp = await client.get(TIKWM_API, params={"url": url}, timeout=30)
        data = resp.json()
        info = data.get("data") or {}
        play = info.get("play") or info.get("wmplay")
        if play:
            return {"play": play, "title": info.get("title") or ""}
    except Exception:
        pass
    return None


async def _ytdlp_resolve(client: httpx.AsyncClient, url: str) -> tuple[str, dict] | None:
    """Try each yt-dlp server's /resolve. Returns (server_base, result)."""
    for base in YTDLP_SERVERS:
        try:
            # Generous timeout: free servers sleep and wake slowly.
            resp = await client.post(f"{base}/resolve", json={"url": url}, timeout=120)
            data = resp.json()
            if data.get("formats"):
                return base, data
        except Exception:
            continue
    return None


async def _ytdlp_merge(
    client: httpx.AsyncClient, base: str, url: str, height: int
) -> dict | None:
    """Ask a yt-dlp server to merge video+audio; poll the job ~3 minutes.
    Returns the finished job dict (with file_url) or None."""
    try:
        resp = await client.post(
            f"{base}/merge", json={"url": url, "height": height}, timeout=60
        )
        job_id = resp.json().get("job_id")
        if not job_id:
            return None
    except Exception:
        return None

    for _ in range(36):  # 36 x 5s = ~3 minutes
        await asyncio.sleep(5)
        try:
            job = (await client.get(f"{base}/job/{job_id}", timeout=30)).json()
        except Exception:
            continue
        status = (job.get("status") or "").lower()
        if status in ("done", "finished", "complete", "completed") and job.get("file_url"):
            return job
        if status in ("error", "failed"):
            return None
    return None


async def _cobalt(
    client: httpx.AsyncClient, url: str, audio_only: bool = False
) -> dict | None:
    """cobalt fallback. Returns {url, kind} or None."""
    payload = (
        {"url": url, "downloadMode": "audio", "audioFormat": "mp3"}
        if audio_only
        else {"url": url, "videoQuality": "1080"}
    )
    try:
        resp = await client.post(
            COBALT_URL,
            json=payload,
            headers={"Accept": "application/json"},
            timeout=120,
        )
        data = resp.json()
    except Exception:
        return None

    status = data.get("status")
    if status in ("tunnel", "redirect", "stream") and data.get("url"):
        return {"url": data["url"], "kind": "audio" if audio_only else "video"}
    if status == "picker" and data.get("picker"):
        first = data["picker"][0]
        kind = "photo" if first.get("type") == "photo" else "video"
        if first.get("url"):
            return {"url": first["url"], "kind": kind}
    return None


# ------------------------------------------------------------ main logic ---


def _quality_keyboard(formats: list[dict]) -> InlineKeyboardMarkup | None:
    """Buttons for each available video height (desc, deduped) + audio only.
    None if the resolve result has no video heights at all."""
    heights = sorted(
        {
            int(f["height"])
            for f in formats
            if _has_video(f) and isinstance(f.get("height"), (int, float)) and f["height"] > 0
        },
        reverse=True,
    )[:MAX_QUALITY_BUTTONS]
    if not heights:
        return None
    buttons = [
        InlineKeyboardButton(f"🎬 {h}p", callback_data=f"dl:q:{h}") for h in heights
    ]
    rows = [buttons[i : i + 2] for i in range(0, len(buttons), 2)]
    rows.append([InlineKeyboardButton("🎵 صوت بس", callback_data="dl:audio")])
    return InlineKeyboardMarkup(rows)


async def _handle_url(update: Update, url: str) -> None:
    message = update.message
    progress = await message.reply_text(TXT_DOWNLOADING)
    await message.chat.send_action(ChatAction.UPLOAD_VIDEO)

    async def finish(text: str | None = None) -> None:
        try:
            if text:
                await progress.edit_text(text)
            else:
                await progress.delete()
        except Exception:
            pass

    async with _new_client() as client:
        # 1) Direct video link: download straight, no resolve needed.
        suffix = await _is_direct_video(client, url)
        if suffix:
            result = await _fetch_and_send(message, client, url, "video", "", suffix)
            if result == "sent":
                await finish()
            elif result == "too_big":
                await finish(TXT_TOO_BIG.format(url=url))
            else:
                await finish(TXT_FAILED)
            return

        # 2) TikTok: no-watermark copy first, immediate download.
        if _is_tiktok(url):
            tik = await _tikwm(client, url)
            if tik:
                result = await _fetch_and_send(
                    message, client, tik["play"], "video", tik["title"]
                )
                if result == "sent":
                    await finish()
                    return
                if result == "too_big":
                    await finish(TXT_TOO_BIG.format(url=tik["play"]))
                    return
                # else fall through to yt-dlp

        # 3) yt-dlp servers: resolve, then offer quality buttons.
        resolved = await _ytdlp_resolve(client, url)
        if resolved:
            base, data = resolved
            title = data.get("title") or ""
            formats = [f for f in data["formats"] if f.get("url")]

            keyboard = _quality_keyboard(formats)
            if keyboard:
                _sessions[message.chat_id] = {
                    "url": url,
                    "base": base,
                    "formats": formats,
                    "title": title,
                    "ts": time.time(),
                }
                text = f"🎬 {title}\n{TXT_CHOOSE}" if title else TXT_CHOOSE
                try:
                    await progress.edit_text(text[:1024], reply_markup=keyboard)
                except Exception:
                    await message.reply_text(text[:1024], reply_markup=keyboard)
                    await finish()
                return

            # No video heights: audio-only result (e.g. SoundCloud), send now.
            audio_only = [f for f in formats if _has_audio(f) and not _has_video(f)]
            if audio_only:
                best = max(audio_only, key=lambda f: _fmt_size(f) or 0)
                ext = (best.get("ext") or "mp3").lstrip(".")
                result = await _fetch_and_send(
                    message, client, best["url"], "audio", title, f".{ext}"
                )
                if result == "sent":
                    await finish()
                    return
                if result == "too_big":
                    await finish(TXT_TOO_BIG.format(url=best["url"]))
                    return

        # 4) cobalt fallback.
        cob = await _cobalt(client, url)
        if cob:
            result = await _fetch_and_send(message, client, cob["url"], cob["kind"], "")
            if result == "sent":
                await finish()
                return
            if result == "too_big":
                await finish(TXT_TOO_BIG.format(url=cob["url"]))
                return

    await finish(TXT_FAILED)


async def _download_quality(
    message: Message, progress: Message, session: dict, height: int
) -> None:
    """Download the tapped quality: combined format if it fits, else merge."""
    url, base, formats, title = (
        session["url"],
        session["base"],
        session["formats"],
        session["title"],
    )

    async def finish(text: str | None = None) -> None:
        try:
            if text:
                await progress.edit_text(text)
            else:
                await progress.delete()
        except Exception:
            pass

    async with _new_client() as client:
        combined = [
            f
            for f in formats
            if _has_video(f) and _has_audio(f) and int(f.get("height") or 0) == height
        ]
        if combined:
            best = max(combined, key=lambda f: _fmt_size(f) or 0)
            if _fmt_size(best) is None or _fmt_size(best) <= MAX_SEND_BYTES:
                result = await _fetch_and_send(message, client, best["url"], "video", title)
                if result == "sent":
                    await finish()
                    return
                if result == "failed":
                    await finish(TXT_FAILED)
                    return
                # too_big: fall through to merge (smaller encode) / link below

        # Separate streams (typical YouTube) or oversized combined: merge.
        try:
            await progress.edit_text(TXT_MERGING)
        except Exception:
            pass
        for merge_base in [base] + [s for s in YTDLP_SERVERS if s != base]:
            job = await _ytdlp_merge(client, merge_base, url, height=height)
            if not job:
                continue
            file_url = job["file_url"]
            if not file_url.startswith("http"):
                file_url = merge_base + file_url
            size = job.get("filesize")
            if isinstance(size, (int, float)) and size > MAX_SEND_BYTES:
                await finish(TXT_TOO_BIG.format(url=file_url))
                return
            result = await _fetch_and_send(
                message, client, file_url, "video", job.get("title") or title
            )
            if result == "sent":
                await finish()
                return
            if result == "too_big":
                await finish(TXT_TOO_BIG.format(url=file_url))
                return
            break  # merge produced a file but sending failed; don't retry blindly

        # Merge unavailable: if a combined format exists, hand over its link.
        if combined:
            best = max(combined, key=lambda f: _fmt_size(f) or 0)
            await finish(TXT_TOO_BIG.format(url=best["url"]))
            return

    await finish(TXT_FAILED)


async def _download_audio(
    message: Message, progress: Message, session: dict
) -> None:
    """Audio only: best audio stream from resolve, else cobalt audio mode."""
    url, formats, title = session["url"], session["formats"], session["title"]

    async def finish(text: str | None = None) -> None:
        try:
            if text:
                await progress.edit_text(text)
            else:
                await progress.delete()
        except Exception:
            pass

    async with _new_client() as client:
        audio_only = [f for f in formats if _has_audio(f) and not _has_video(f)]
        if audio_only:
            best = max(
                audio_only,
                key=lambda f: (f.get("abr") or 0, _fmt_size(f) or 0),
            )
            ext = (best.get("ext") or "mp3").lstrip(".")
            result = await _fetch_and_send(
                message, client, best["url"], "audio", title, f".{ext}"
            )
            if result == "sent":
                await finish()
                return
            if result == "too_big":
                await finish(TXT_TOO_BIG.format(url=best["url"]))
                return
            # failed: try cobalt below

        cob = await _cobalt(client, url, audio_only=True)
        if cob:
            result = await _fetch_and_send(
                message, client, cob["url"], "audio", title, ".mp3"
            )
            if result == "sent":
                await finish()
                return
            if result == "too_big":
                await finish(TXT_TOO_BIG.format(url=cob["url"]))
                return

    await finish(TXT_NO_AUDIO)


# --------------------------------------------------------------- handlers --


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    await update.message.reply_text(TXT_START)


async def on_message(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    text = update.message.text or ""
    match = URL_RE.search(text)
    if not match:
        await update.message.reply_text(TXT_HINT)
        return

    user_id = update.effective_user.id
    if user_id in _busy_users:
        await update.message.reply_text(TXT_BUSY)
        return

    _busy_users.add(user_id)
    try:
        await _handle_url(update, match.group(0))
    except Exception:
        # Never crash on bad input or a flaky backend.
        try:
            await update.message.reply_text(TXT_FAILED)
        except Exception:
            pass
    finally:
        # Released once buttons are shown; the callback re-acquires it.
        _busy_users.discard(user_id)


async def on_quality_tap(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    await query.answer()
    message = query.message
    if message is None:
        return

    session = _sessions.get(message.chat_id)
    if not session or time.time() - session["ts"] > SESSION_TTL:
        _sessions.pop(message.chat_id, None)
        try:
            await message.edit_text(TXT_STALE)
        except Exception:
            pass
        return

    user_id = update.effective_user.id
    if user_id in _busy_users:
        await query.answer(TXT_BUSY, show_alert=True)
        return

    _busy_users.add(user_id)
    try:
        # Turn the choice message into the progress message (drops buttons).
        try:
            await message.edit_text(TXT_DOWNLOADING)
        except Exception:
            pass
        await message.chat.send_action(ChatAction.UPLOAD_VIDEO)
        if query.data == "dl:audio":
            await _download_audio(message, message, session)
        else:
            height = int(query.data.rsplit(":", 1)[1])
            await _download_quality(message, message, session, height)
    except Exception:
        try:
            await message.reply_text(TXT_FAILED)
        except Exception:
            pass
    finally:
        _busy_users.discard(user_id)


def main() -> None:
    if not BOT_TOKEN:
        raise SystemExit("BOT_TOKEN env var is missing. Get one from @BotFather.")

    app = Application.builder().token(BOT_TOKEN).build()
    app.add_handler(CommandHandler("start", start))
    app.add_handler(CallbackQueryHandler(on_quality_tap, pattern=r"^dl:"))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, on_message))

    if WEBHOOK_URL:
        # Token as the path keeps the webhook URL unguessable.
        app.run_webhook(
            listen="0.0.0.0",
            port=PORT,
            url_path=BOT_TOKEN,
            webhook_url=f"{WEBHOOK_URL}/{BOT_TOKEN}",
        )
    else:
        app.run_polling()


if __name__ == "__main__":
    main()
