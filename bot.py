#!/usr/bin/env python3
"""
Telegram downloader bot for Mohamed.

Send the bot any social-media link (TikTok, YouTube, Instagram, Facebook,
X, SoundCloud, ...) and it downloads the media and sends it back.

Backends (already running, free):
  - yt-dlp servers: Railway first, then Render.
      POST /resolve {url}        -> {title, thumbnail, formats:[...]} | {error}
      POST /merge   {url,height} -> {job_id, ...}
      GET  /job/<id>             -> {status, file_url, title, height, filesize}
  - cobalt server: POST {url, videoQuality} -> {status, url} | {status:"picker", picker:[...]}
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

import httpx
from telegram import Update
from telegram.constants import ChatAction
from telegram.ext import (
    Application,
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

# One download per user at a time, so the free backends are not overloaded.
_busy_users: set[int] = set()

# ------------------------------------------------------------- Arabic text -

TXT_START = (
    "أهلاً بيك 👋\n"
    "ابعتلي أي لينك من السوشيال ميديا — تيك توك، يوتيوب، انستجرام، "
    "فيسبوك، إكس، وغيرهم — وأنا أنزّلهولك على طول 🎬\n\n"
    "ملحوظة: أول طلب بعد فترة سكون ممكن ياخد وقت شوية عشان السيرفرات "
    "المجانية بتنام، فاستنى عليّا حبة 😴"
)
TXT_HINT = "ابعتلي لينك فيديو أو صوت من أي منصة وأنا أنزّلهولك 🎬"
TXT_BUSY = "استنى عليّا، أنا شغال على اللينك اللي قبله دلوقتي ⏳"
TXT_DOWNLOADING = "⏳ بنزّل..."
TXT_MERGING = "⏳ الفيديو محتاج دمج صوت وصورة، استنى عليّا شوية..."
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


async def _send_media_file(update: Update, path: str, kind: str, caption: str) -> bool:
    """Send a downloaded file as video/audio/photo. True on success."""
    caption = (caption or "")[:1024]
    try:
        with open(path, "rb") as fh:
            if kind == "audio":
                await update.message.reply_audio(fh, caption=caption or None)
            elif kind == "photo":
                await update.message.reply_photo(fh, caption=caption or None)
            else:
                await update.message.reply_video(
                    fh, caption=caption or None, supports_streaming=True
                )
        return True
    except Exception:
        return False


async def _fetch_and_send(
    update: Update, client: httpx.AsyncClient, media_url: str, kind: str, caption: str
) -> str:
    """Download media_url and send it. Returns 'sent', 'too_big', or 'failed'."""
    suffix = {"audio": ".mp3", "photo": ".jpg"}.get(kind, ".mp4")
    path = await _download_to_file(client, media_url, suffix, MAX_SEND_BYTES)
    if path is None:
        return "too_big"
    try:
        return "sent" if await _send_media_file(update, path, kind, caption) else "failed"
    finally:
        try:
            os.unlink(path)
        except OSError:
            pass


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


async def _cobalt(client: httpx.AsyncClient, url: str) -> dict | None:
    """cobalt fallback. Returns {url, kind} or None."""
    try:
        resp = await client.post(
            COBALT_URL,
            json={"url": url, "videoQuality": "1080"},
            headers={"Accept": "application/json"},
            timeout=120,
        )
        data = resp.json()
    except Exception:
        return None

    status = data.get("status")
    if status in ("tunnel", "redirect", "stream") and data.get("url"):
        return {"url": data["url"], "kind": "video"}
    if status == "picker" and data.get("picker"):
        first = data["picker"][0]
        kind = "photo" if first.get("type") == "photo" else "video"
        if first.get("url"):
            return {"url": first["url"], "kind": kind}
    return None


# ------------------------------------------------------------ main logic ---


async def _handle_url(update: Update, url: str) -> None:
    progress = await update.message.reply_text(TXT_DOWNLOADING)
    await update.message.chat.send_action(ChatAction.UPLOAD_VIDEO)

    async def finish(text: str | None = None) -> None:
        try:
            if text:
                await progress.edit_text(text)
            else:
                await progress.delete()
        except Exception:
            pass

    async with httpx.AsyncClient(
        headers={"User-Agent": "Mozilla/5.0 (compatible; MusllimDownloaderBot/1.0)"}
    ) as client:
        # 1) TikTok: no-watermark copy first.
        if _is_tiktok(url):
            tik = await _tikwm(client, url)
            if tik:
                result = await _fetch_and_send(
                    update, client, tik["play"], "video", tik["title"]
                )
                if result == "sent":
                    await finish()
                    return
                if result == "too_big":
                    await finish(TXT_TOO_BIG.format(url=tik["play"]))
                    return
                # else fall through to yt-dlp

        # 2) yt-dlp servers.
        resolved = await _ytdlp_resolve(client, url)
        if resolved:
            base, data = resolved
            title = data.get("title") or ""
            formats = [f for f in data["formats"] if f.get("url")]

            combined = [f for f in formats if _has_video(f) and _has_audio(f)]
            video_only = [f for f in formats if _has_video(f) and not _has_audio(f)]
            audio_only = [f for f in formats if _has_audio(f) and not _has_video(f)]

            # Best combined (audio+video) format that fits Telegram's limit.
            fits = [
                f
                for f in combined
                if _fmt_size(f) is None or _fmt_size(f) <= MAX_SEND_BYTES
            ]
            if fits:
                best = max(fits, key=lambda f: f.get("height") or 0)
                result = await _fetch_and_send(update, client, best["url"], "video", title)
                if result == "sent":
                    await finish()
                    return
                if result == "too_big" and not video_only:
                    await finish(TXT_TOO_BIG.format(url=best["url"]))
                    return
                # too big / failed but separate streams exist -> try merge below

            # Separate streams (typical YouTube): merge server-side at 720p
            # (1080p usually blows the 50 MB limit; merge guard is 700 MB).
            if video_only:
                try:
                    await progress.edit_text(TXT_MERGING)
                except Exception:
                    pass
                job = await _ytdlp_merge(client, base, url, height=720)
                if job:
                    file_url = job["file_url"]
                    if not file_url.startswith("http"):
                        file_url = base + file_url
                    size = job.get("filesize")
                    if isinstance(size, (int, float)) and size > MAX_SEND_BYTES:
                        await finish(TXT_TOO_BIG.format(url=file_url))
                        return
                    result = await _fetch_and_send(
                        update, client, file_url, "video", job.get("title") or title
                    )
                    if result == "sent":
                        await finish()
                        return
                    if result == "too_big":
                        await finish(TXT_TOO_BIG.format(url=file_url))
                        return

            # Combined exists but is simply too big: hand over the direct link.
            if combined:
                best = max(combined, key=lambda f: f.get("height") or 0)
                await finish(TXT_TOO_BIG.format(url=best["url"]))
                return

            # Audio-only result (e.g. SoundCloud).
            if audio_only:
                best = max(audio_only, key=lambda f: _fmt_size(f) or 0)
                result = await _fetch_and_send(update, client, best["url"], "audio", title)
                if result == "sent":
                    await finish()
                    return
                if result == "too_big":
                    await finish(TXT_TOO_BIG.format(url=best["url"]))
                    return

        # 3) cobalt fallback.
        cob = await _cobalt(client, url)
        if cob:
            result = await _fetch_and_send(update, client, cob["url"], cob["kind"], "")
            if result == "sent":
                await finish()
                return
            if result == "too_big":
                await finish(TXT_TOO_BIG.format(url=cob["url"]))
                return

    await finish(TXT_FAILED)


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
        _busy_users.discard(user_id)


def main() -> None:
    if not BOT_TOKEN:
        raise SystemExit("BOT_TOKEN env var is missing. Get one from @BotFather.")

    app = Application.builder().token(BOT_TOKEN).build()
    app.add_handler(CommandHandler("start", start))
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
