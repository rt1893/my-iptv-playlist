const { spawn } = require("node:child_process");
const { randomUUID } = require("node:crypto");
const dns = require("node:dns/promises");
const fs = require("node:fs");
const http = require("node:http");
const net = require("node:net");
const os = require("node:os");
const path = require("node:path");
const { Readable } = require("node:stream");

const ROOT = __dirname;
const HOST = "127.0.0.1";
const PORT = Number(process.env.PORT || 8000);
const MAX_REDIRECTS = 5;
const MAX_TRANSCODES = 2;
const TRANSCODE_IDLE_MS = 2 * 60 * 1000;
const transcodes = new Map();

const blockedAddresses = new net.BlockList();
const globalIpv6 = new net.BlockList();
for (const [range, prefix] of [
  ["0.0.0.0", 8], ["10.0.0.0", 8], ["100.64.0.0", 10], ["127.0.0.0", 8],
  ["169.254.0.0", 16], ["172.16.0.0", 12], ["192.0.0.0", 24],
  ["192.0.2.0", 24], ["192.168.0.0", 16], ["198.18.0.0", 15],
  ["198.51.100.0", 24], ["203.0.113.0", 24], ["224.0.0.0", 4],
  ["240.0.0.0", 4]
]) blockedAddresses.addSubnet(range, prefix, "ipv4");
globalIpv6.addSubnet("2000::", 3, "ipv6");
for (const [range, prefix] of [
  ["2001:db8::", 32], ["2001::", 23], ["2002::", 16], ["3fff::", 20]
]) blockedAddresses.addSubnet(range, prefix, "ipv6");

function isPublicAddress(address) {
  const family = net.isIP(address);
  if (!family) return false;
  return family === 4
    ? !blockedAddresses.check(address, "ipv4")
    : globalIpv6.check(address, "ipv6") && !blockedAddresses.check(address, "ipv6");
}

async function validateRemoteUrl(value) {
  const url = new URL(value);
  if (!["http:", "https:"].includes(url.protocol) || url.username || url.password) {
    throw new Error("Only public HTTP(S) stream URLs are allowed.");
  }
  const hostname = url.hostname.replace(/^\[|\]$/g, "");
  if (hostname === "localhost" || hostname.endsWith(".localhost")) {
    throw new Error("Local network stream URLs are not allowed.");
  }

  const addresses = net.isIP(hostname)
    ? [{ address: hostname }]
    : await dns.lookup(hostname, { all: true, verbatim: true });
  if (!addresses.length || addresses.some(({ address }) => !isPublicAddress(address))) {
    throw new Error("The stream host does not resolve exclusively to public IP addresses.");
  }
  return url;
}

function safeRequestHeaders(request, userAgent, referrer) {
  const headers = { accept: request.headers.accept || "*/*" };
  const effectiveUserAgent = userAgent || request.headers["user-agent"];
  if (typeof effectiveUserAgent === "string" && effectiveUserAgent.length <= 512) {
    headers["user-agent"] = effectiveUserAgent;
  }
  if (typeof referrer === "string" && referrer.length <= 2048) {
    let parsed;
    try {
      parsed = new URL(referrer);
    } catch {
      throw new Error("The playlist contains an invalid HTTP referrer.");
    }
    if (!["http:", "https:"].includes(parsed.protocol)) {
      throw new Error("Only HTTP(S) referrers are allowed.");
    }
    headers.referer = parsed.href;
  }
  if (request.headers.range) headers.range = request.headers.range;
  return headers;
}

async function fetchRemote(initialUrl, headers, signal) {
  let url = initialUrl;
  for (let redirectCount = 0; redirectCount <= MAX_REDIRECTS; redirectCount++) {
    await validateRemoteUrl(url);
    const response = await fetch(url, { headers, redirect: "manual", signal });
    if (![301, 302, 303, 307, 308].includes(response.status)) return response;
    const location = response.headers.get("location");
    await response.body?.cancel();
    if (!location || redirectCount === MAX_REDIRECTS) {
      throw new Error("The stream redirected too many times.");
    }
    url = new URL(location, url).href;
  }
  throw new Error("The stream redirected too many times.");
}

function proxyUrl(url, userAgent, referrer) {
  const params = new URLSearchParams({ url });
  if (userAgent) params.set("ua", userAgent);
  if (referrer) params.set("ref", referrer);
  return `/proxy?${params}`;
}

function rewriteManifest(body, baseUrl, userAgent, referrer) {
  return body.split(/\r?\n/).map(line => {
    const trimmed = line.trim();
    if (!trimmed) return line;
    if (trimmed.startsWith("#")) {
      return line.replace(/URI="([^"]+)"/g, (_match, uri) => {
        return `URI="${proxyUrl(new URL(uri, baseUrl).href, userAgent, referrer)}"`;
      });
    }
    return proxyUrl(new URL(trimmed, baseUrl).href, userAgent, referrer);
  }).join("\n");
}

async function readJsonBody(request) {
  let body = "";
  for await (const chunk of request) {
    body += chunk;
    if (body.length > 16_384) throw new Error("The transcoding request is too large.");
  }
  try {
    return JSON.parse(body);
  } catch {
    throw new Error("The transcoding request must contain valid JSON.");
  }
}

function transcodeOptions(input) {
  if (!input || typeof input.url !== "string" || input.url.length > 8192) {
    throw new Error("A valid stream URL is required.");
  }
  const userAgent = typeof input.userAgent === "string" ? input.userAgent : "";
  const referrer = typeof input.referrer === "string" ? input.referrer : "";
  if (userAgent.length > 512 || /[\r\n]/.test(userAgent)) {
    throw new Error("The stream user-agent is invalid.");
  }
  if (referrer) {
    let parsed;
    try {
      parsed = new URL(referrer);
    } catch {
      throw new Error("The stream referrer is invalid.");
    }
    if (!["http:", "https:"].includes(parsed.protocol)) {
      throw new Error("Only HTTP(S) referrers are allowed.");
    }
  }
  return { url: input.url, userAgent, referrer };
}

function refreshTranscodeExpiry(id, session) {
  clearTimeout(session.idleTimer);
  session.idleTimer = setTimeout(() => {
    void stopTranscode(id);
  }, TRANSCODE_IDLE_MS);
  session.idleTimer.unref();
}

async function stopTranscode(id) {
  const session = transcodes.get(id);
  if (!session) return;
  transcodes.delete(id);
  clearTimeout(session.idleTimer);

  if (session.process.exitCode === null) {
    const exited = new Promise(resolve => session.process.once("exit", resolve));
    session.process.kill("SIGTERM");
    await Promise.race([exited, new Promise(resolve => setTimeout(resolve, 1500))]);
    if (session.process.exitCode === null) session.process.kill("SIGKILL");
  }

  await fs.promises.rm(session.directory, { recursive: true, force: true });
}

async function waitForTranscode(session, timeoutMs = 30_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (session.failure) throw new Error(session.failure);
    try {
      const details = await fs.promises.stat(path.join(session.directory, "index.m3u8"));
      if (details.size > 0) return;
    } catch (error) {
      if (error.code !== "ENOENT") throw error;
    }
    await new Promise(resolve => setTimeout(resolve, 250));
  }
  throw new Error("FFmpeg did not produce a playable stream before the timeout.");
}

async function startTranscode(options) {
  if (transcodes.size >= MAX_TRANSCODES) {
    throw new Error("The maximum number of simultaneous transcodes is already running.");
  }
  await validateRemoteUrl(options.url);

  const id = randomUUID();
  const directory = await fs.promises.mkdtemp(path.join(os.tmpdir(), `iptv-transcode-${id}-`));
  const proxyParams = new URLSearchParams({ url: options.url });
  if (options.userAgent) proxyParams.set("ua", options.userAgent);
  if (options.referrer) proxyParams.set("ref", options.referrer);
  const inputUrl = `http://${HOST}:${PORT}/proxy?${proxyParams}`;
  const segmentPath = path.join(directory, "segment_%06d.ts");
  const outputPath = path.join(directory, "index.m3u8");
  const args = [
    "-hide_banner", "-loglevel", "error",
    "-i", inputUrl,
    "-map", "0:v:0?", "-map", "0:a:0?",
    "-c:v", "libx264", "-preset", "ultrafast", "-tune", "zerolatency",
    "-pix_fmt", "yuv420p", "-profile:v", "baseline", "-g", "50", "-keyint_min", "50",
    "-c:a", "libmp3lame", "-b:a", "128k", "-ar", "44100", "-ac", "2",
    "-f", "hls", "-hls_time", "4", "-hls_list_size", "8",
    "-hls_flags", "delete_segments+append_list+omit_endlist",
    "-hls_segment_filename", segmentPath, outputPath
  ];
  const child = spawn(process.env.FFMPEG_PATH || "ffmpeg", args, { stdio: ["ignore", "ignore", "pipe"] });
  const session = { directory, process: child, failure: "", logs: "", idleTimer: null };
  transcodes.set(id, session);
  refreshTranscodeExpiry(id, session);

  child.stderr.setEncoding("utf8");
  child.stderr.on("data", chunk => {
    session.logs = `${session.logs}${chunk}`.slice(-8192);
  });
  child.on("error", error => {
    session.failure = error.code === "ENOENT"
      ? "FFmpeg is not installed or FFMPEG_PATH is invalid. Install FFmpeg, then restart the player."
      : `Could not start FFmpeg: ${error.message}`;
  });
  child.on("exit", (code, signal) => {
    if (code !== 0 && !session.failure) {
      session.failure = `FFmpeg stopped (${signal || `exit ${code}`}). ${session.logs.trim()}`;
    }
  });

  try {
    await waitForTranscode(session);
    return { id, playlistUrl: `/transcode/${id}/index.m3u8` };
  } catch (error) {
    await stopTranscode(id);
    throw error;
  }
}

function serveTranscodeFile(response, id, filename) {
  const session = transcodes.get(id);
  if (!session) {
    response.writeHead(404);
    response.end("Transcode session not found or expired.");
    return;
  }
  refreshTranscodeExpiry(id, session);
  const fullPath = path.join(session.directory, filename);
  fs.stat(fullPath, (error, details) => {
    if (error) {
      response.writeHead(error.code === "ENOENT" ? 404 : 500);
      response.end(error.code === "ENOENT" ? "Stream segment is not ready." : "Could not read the transcoded stream.");
      return;
    }
    response.writeHead(200, {
      "content-type": filename.endsWith(".m3u8")
        ? "application/vnd.apple.mpegurl"
        : "video/mp2t",
      "content-length": details.size,
      "cache-control": "no-store"
    });
    fs.createReadStream(fullPath).pipe(response);
  });
}

function isSameOriginRequest(request, host) {
  const origin = request.headers.origin;
  if (!origin) return true;
  try {
    const parsed = new URL(origin);
    return parsed.protocol === "http:" && parsed.host === host;
  } catch {
    return false;
  }
}

function sendFile(response, filename, contentType) {
  fs.readFile(path.join(ROOT, filename), (error, contents) => {
    if (error) {
      response.writeHead(500);
      response.end("Could not read the player files.");
      return;
    }
    response.writeHead(200, {
      "content-type": contentType,
      "content-length": contents.length,
      "cache-control": "no-store"
    });
    response.end(contents);
  });
}

const server = http.createServer(async (request, response) => {
  const host = request.headers.host || "";
  if (!/^127\.0\.0\.1(?::\d+)?$/.test(host) && !/^localhost(?::\d+)?$/.test(host)) {
    response.writeHead(403);
    response.end("This player only accepts local connections.");
    return;
  }

  response.setHeader("access-control-allow-origin", "*");
  response.setHeader("access-control-allow-methods", "GET, HEAD, OPTIONS");
  response.setHeader("access-control-allow-headers", "Range");
  response.setHeader("access-control-expose-headers", "Accept-Ranges, Content-Length, Content-Range");
  if (request.method === "OPTIONS") {
    response.writeHead(204);
    response.end();
    return;
  }

  const requestUrl = new URL(request.url, `http://${host}`);
  if ((request.method === "POST" || request.method === "DELETE") && !isSameOriginRequest(request, host)) {
    response.writeHead(403);
    response.end("Cross-origin transcode requests are not allowed.");
    return;
  }
  if (requestUrl.pathname === "/" || requestUrl.pathname === "/index.html") {
    sendFile(response, "index.html", "text/html; charset=utf-8");
    return;
  }
  if (requestUrl.pathname === "/all.m3u") {
    sendFile(response, "all.m3u", "application/vnd.apple.mpegurl; charset=utf-8");
    return;
  }
  if (requestUrl.pathname === "/transcode" && request.method === "POST") {
    if (!/^application\/json(?:\s*;|$)/i.test(request.headers["content-type"] || "")) {
      response.writeHead(415, { "content-type": "application/json; charset=utf-8" });
      response.end(JSON.stringify({ error: "Transcode requests must use application/json." }));
      return;
    }
    try {
      const options = transcodeOptions(await readJsonBody(request));
      const result = await startTranscode(options);
      if (request.aborted) {
        await stopTranscode(result.id);
        return;
      }
      response.writeHead(201, { "content-type": "application/json; charset=utf-8" });
      response.end(JSON.stringify(result));
    } catch (error) {
      const status = error.message.includes("maximum number") ? 429
        : error.message.includes("did not produce") ? 504
          : error.message.includes("FFmpeg") ? 503
            : 400;
      response.writeHead(status, { "content-type": "application/json; charset=utf-8" });
      response.end(JSON.stringify({ error: error.message }));
    }
    return;
  }
  const transcodeFile = requestUrl.pathname.match(
    /^\/transcode\/([0-9a-f-]{36})\/(index\.m3u8|segment_\d+\.ts)$/
  );
  if (transcodeFile && request.method === "GET") {
    serveTranscodeFile(response, transcodeFile[1], transcodeFile[2]);
    return;
  }
  const transcodeSession = requestUrl.pathname.match(/^\/transcode\/([0-9a-f-]{36})$/);
  if (transcodeSession && request.method === "DELETE") {
    await stopTranscode(transcodeSession[1]);
    response.writeHead(204);
    response.end();
    return;
  }
  if (requestUrl.pathname !== "/proxy" || !["GET", "HEAD"].includes(request.method)) {
    response.writeHead(404);
    response.end("Not found.");
    return;
  }

  const target = requestUrl.searchParams.get("url");
  if (!target || target.length > 8192) {
    response.writeHead(400);
    response.end("A valid stream URL is required.");
    return;
  }

  try {
    const headers = safeRequestHeaders(
      request,
      requestUrl.searchParams.get("ua"),
      requestUrl.searchParams.get("ref")
    );
    const controller = new AbortController();
    response.on("close", () => {
      if (!response.writableEnded) controller.abort();
    });
    const upstream = await fetchRemote(target, headers, controller.signal);
    const contentType = upstream.headers.get("content-type") || "application/octet-stream";
    const isManifest = /mpegurl/i.test(contentType) || /\.m3u8?(?:$|[?#])/i.test(new URL(target).pathname);

    response.writeHead(upstream.status, {
      "content-type": contentType,
      ...(request.method === "HEAD" && upstream.headers.has("content-length") && !isManifest
        ? { "content-length": upstream.headers.get("content-length") }
        : {}),
      ...(upstream.headers.has("content-range")
        ? { "content-range": upstream.headers.get("content-range") }
        : {}),
      ...(upstream.headers.has("accept-ranges")
        ? { "accept-ranges": upstream.headers.get("accept-ranges") }
        : {}),
      ...(upstream.headers.has("cache-control")
        ? { "cache-control": upstream.headers.get("cache-control") }
        : {})
    });

    if (request.method === "HEAD" || !upstream.body) {
      await upstream.body?.cancel();
      response.end();
      return;
    }

    if (isManifest) {
      const manifest = rewriteManifest(
        await upstream.text(),
        upstream.url || target,
        headers["user-agent"],
        headers.referer
      );
      response.end(manifest);
      return;
    }

    const stream = Readable.fromWeb(upstream.body);
    response.on("close", () => {
      if (!response.writableEnded) stream.destroy();
    });
    stream.on("error", () => response.destroy());
    stream.pipe(response);
  } catch (error) {
    if (response.headersSent) {
      response.destroy();
      return;
    }
    response.writeHead(502, { "content-type": "text/plain; charset=utf-8" });
    response.end(`Stream proxy error: ${error.message}`);
  }
});

server.listen(PORT, HOST, () => {
  console.log(`M3U player listening at http://${HOST}:${PORT}`);
});

async function shutdown() {
  server.close();
  await Promise.all([...transcodes.keys()].map(id => stopTranscode(id)));
}

for (const signal of ["SIGINT", "SIGTERM"]) {
  process.once(signal, () => {
    void shutdown().catch(error => {
      console.error(`Could not cleanly stop transcoding sessions: ${error.message}`);
      process.exitCode = 1;
    });
  });
}
