# YouTube Downloader — local server

A small self-contained Rust web app that downloads YouTube video/audio with
**yt-dlp**, served as a local web UI. Paste a URL, pick a format, and the file
lands in `downloaded/`. It can also merge video+audio into a phone-friendly MP4,
extract MP3, download subtitles, and preview results in a built-in player.

## Features

- **Format list** — every format comes straight from yt-dlp, so whatever is shown
  is actually downloadable (no phantom itags).
- **One-click combo** — download 1080p video (137) + audio (251) and merge into a
  phone-ready H.264/AAC MP4 (`-movflags +faststart`), with a progress bar.
- **MP3** — extract audio to MP3 from any track that has sound.
- **Subtitles** — download subs/captions as SRT, TXT, VTT, TTML, SRV1–3, JSON3,
  ASS or LRC. The language list is filtered to **Russian, English and the video's
  original language** (YouTube otherwise offers hundreds of auto-translations).
- **File explorer** — lists `downloaded/`, opens the folder in Explorer, and plays
  files in a small in-page player.
- **Auto-tooling** — yt-dlp is found next to the binary (downloaded/updated
  automatically); the **deno** JS runtime that recent YouTube extraction needs is
  offered for one-click install from the UI.
- **Port fallback** — binds the first free port of **8080 → 8081 → 8082**.
- **Graceful stop** — Ctrl+C, or `POST /shutdown`.

## Requirements

- **Rust** (stable) — <https://rustup.rs>
- **FFmpeg** on `PATH` (provides `ffmpeg` + `ffprobe`) — needed for merging,
  MP3, and subtitle conversion. <https://www.gyan.dev/ffmpeg/builds/> or `winget install Gyan.FFmpeg`.
- `yt-dlp.exe` and `deno.exe` are fetched automatically (yt-dlp on first run,
  deno from the UI banner). No manual setup needed.

## Build

```powershell
cargo build --release
```

Binary: `target\release\downloader.exe`.

## Run

```powershell
.\target\release\downloader.exe
```

Then open **http://localhost:8080** (or 8081 / 8082 if 8080 is busy — the console
prints the chosen port). Set a different base port with `DOWNLOADER_PORT`:

```powershell
$env:DOWNLOADER_PORT = "9090"; .\target\release\downloader.exe
```

## Cookies (age-restricted videos & HTTP 429)

Anonymous requests get rate-limited (**HTTP 429 Too Many Requests**) — especially
on shared/CGNAT connections like **Starlink** — and age-restricted videos require
a sign-in. Passing your browser's YouTube cookies (an authenticated session)
fixes both. Set one of:

```powershell
# Use a browser's cookies directly (Firefox is the reliable choice on Windows):
$env:DOWNLOADER_COOKIES_BROWSER = "firefox"; .\target\release\downloader.exe

# …or an exported Netscape cookies.txt:
$env:DOWNLOADER_COOKIES_FILE = "C:\path\cookies.txt"; .\target\release\downloader.exe
```

> On Windows, Chrome/Edge encrypt their cookie store and yt-dlp **cannot read it
> directly** — use `firefox` (logged into YouTube) for the env var, or the Chrome
> extension below. The browser you *view* the app in does not matter; the server
> reads the cookies.

## Chrome extension (optional)

`extension/` is an unpacked Chrome extension that opens the app in its own tab and
sends **Chrome's** YouTube cookies to the server (so Chrome users get authenticated
requests without exporting anything).

1. `chrome://extensions` → enable **Developer mode** → **Load unpacked** → pick the
   `extension` folder.
2. Start `downloader.exe`, then click the toolbar icon.

Note: the uploaded cookies take precedence over `DOWNLOADER_COOKIES_*`. If you want
the server to use **Firefox** cookies, open `http://localhost:8080` directly and do
**not** use the extension (it would overwrite them with Chrome's).

## Layout

```
downloader/
  Cargo.toml
  build.rs            # embeds the Windows .exe icon (assets/icon.ico)
  assets/             # app icon (ico/png)
  src/
    main.rs           # entrypoint (reads DOWNLOADER_PORT)
    lib.rs            # yt-dlp wrapper: formats, downloads, subtitles, cookies, deno
    server.rs         # HTTP server, endpoints, HTML rendering
    index.html        # single-page UI (compiled into the binary)
  extension/          # Chrome extension (window.html/js, background.js, manifest)
  downloaded/         # output files (git-ignored)
```

`yt-dlp.exe`, `deno.exe`, `cookies.txt` and `downloaded/` are git-ignored.
