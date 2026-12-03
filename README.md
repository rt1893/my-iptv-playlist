# my-iptv-playlist

## Browser player

Start the local player server from this folder:

```sh
node server.js
```

Open [http://127.0.0.1:8000](http://127.0.0.1:8000). The player loads `all.m3u` automatically; use **Open playlist** to select another M3U file. Playback is transcoded to browser-friendly H.264/MP3 by default; use **Try direct playback** to skip transcoding for a channel. HLS playback in Chrome and Firefox uses hls.js from jsDelivr, so an internet connection is needed.

The local server proxies HLS manifests and media segments so the browser can play streams that require CORS support, and forwards playlist `http-user-agent` and `http-referrer`/`#EXTVLCOPT` options. Some streams still use audio/video codecs or profiles that the browser cannot decode; use the optional transcoding mode below for those. For safety, the server listens only on loopback and refuses stream hosts that resolve to private or reserved IP addresses. Keep it running only while using the player.

Default transcoding requires FFmpeg (`ffmpeg` on `PATH`, or set `FFMPEG_PATH`), converts the stream to H.264/MP3 HLS, and can use significant CPU. The server allows at most two concurrent transcodes and automatically stops idle sessions.