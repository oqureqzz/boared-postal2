/*
 * POSTAL 2 streaming data layer (BoarED build, based on thirstygithub/postal2).
 *
 * The 4.8 GB game archive lives upstream as 241 chunks of ~20 MB. This layer
 * streams chunks on demand, downloads several chunks in parallel (including
 * prefetching ahead while the engine reads sequentially), fails over between
 * mirror CDNs, retries transient network errors instead of aborting the boot,
 * keeps the hottest 64 chunks in memory, and saves downloaded chunks in the
 * browser's Cache Storage so later launches load from disk.
 *
 * Kept as a classic script so upstream's page wiring (data-chunks-base and
 * data-runtime-base on the script tag) keeps working. data-chunks-base may be
 * one URL or a comma/whitespace-separated list of mirror base URLs.
 */
(() => {
  const fetchFile = globalThis.fetch.bind(globalThis);
  const settings = globalThis.document?.currentScript?.dataset || {};
  const runtimeBase = settings.runtimeBase || '';
  const baseHref = globalThis.location?.href || 'http://localhost/';
  const splitBases = value => String(value || '').split(/[\s,]+/).filter(Boolean)
    .map(base => new URL(base, baseHref).href.replace(/\/?$/, '/'));
  const chunksBases = splitBases(settings.chunksBase);

  const CACHE_PARTS = 64;          // hot chunks kept in memory (~1.28 GiB)
  const MAX_DOWNLOADS = 4;         // parallel downloads per archive
  const PREFETCH_AHEAD = 3;        // chunks fetched ahead while streaming
  const PART_TIMEOUT_MS = 45000;   // per-mirror request timeout
  const CHUNK_CACHE = 'postal2-chunks-v1';
  const RUNTIME_CACHE = 'postal2-runtime-v1';

  const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
  const describeError = error => !error ? 'network error'
    : error.name === 'AbortError' ? 'timed out' : (error.message || String(error));

  /* ------------------------------------------------------- browser cache */

  const cacheHandles = new Map();
  let cacheDisabled = !(globalThis.caches && globalThis.isSecureContext);
  let cacheWriteBlocked = false;

  function openCache(name) {
    if (cacheDisabled) return Promise.resolve(null);
    if (!cacheHandles.has(name)) {
      cacheHandles.set(name, caches.open(name).catch(error => {
        cacheDisabled = true;
        console.warn('[data] browser cache unavailable: ' + (error?.message || error));
        return null;
      }));
    }
    return cacheHandles.get(name);
  }

  async function cacheRead(name, key) {
    const cache = await openCache(name);
    if (!cache) return null;
    try {
      const response = await cache.match(key);
      return response ? new Uint8Array(await response.arrayBuffer()) : null;
    } catch (error) {
      return null;
    }
  }

  async function cacheWrite(name, key, bytes) {
    // After a quota failure keep reading what is already cached, but stop writing.
    if (cacheWriteBlocked) return;
    const cache = await openCache(name);
    if (!cache) return;
    try {
      await cache.put(key, new Response(bytes, { headers: { 'Content-Type': 'application/octet-stream' } }));
    } catch (error) {
      cacheWriteBlocked = true;
      console.warn('[data] browser cache is full or unavailable (' + (error?.message || error) + '); continuing without saving new chunks');
    }
  }

  async function cacheDelete(name, key) {
    const cache = await openCache(name);
    if (cache) try { await cache.delete(key); } catch (error) {}
  }

  /* ------------------------------------------------------------ progress */

  let chunkArchiveRef = null;

  function emit(state) {
    if (typeof globalThis.postal2Progress === 'function') { globalThis.postal2Progress(state); return; }
    const element = globalThis.document?.getElementById?.('status');
    if (element && state.text) element.textContent = state.text;
  }

  function currentSpeed(stats) {
    if (!stats || !stats.netSamples.length) return 0;
    const now = Date.now();
    while (stats.netSamples.length > 1 && now - stats.netSamples[0].at > 15000) stats.netSamples.shift();
    const first = stats.netSamples[0], last = stats.netSamples[stats.netSamples.length - 1];
    const span = (last.at - first.at) / 1000;
    if (span >= 0.5) return Math.max(0, (last.bytes - first.bytes) / span);
    if (stats.netStartedAt && now - stats.netStartedAt >= 0.5) return stats.netBytes / ((now - stats.netStartedAt) / 1000);
    return 0;
  }

  function chunkSnapshot(phase, message) {
    const archive = chunkArchiveRef;
    const stats = archive?.stats;
    const total = archive ? archive.parts.length : 0;
    const done = stats ? stats.resolved.size : 0;
    const totalBytes = archive ? archive.totalSize : 0;
    const bytes = stats ? stats.resolvedBytes : 0;
    const speed = currentSpeed(stats);
    const percent = total ? Math.min(100, Math.floor(done / total * 100)) : 0;
    // Keep showing a network problem while any chunk is still waiting for a retry.
    if (phase === 'data' && archive?.trouble) {
      const now = Date.now();
      let activeTrouble = null;
      for (const [file, trouble] of archive.trouble) {
        if (trouble.until <= now) archive.trouble.delete(file);
        else if (!activeTrouble) activeTrouble = trouble;
      }
      if (activeTrouble) { phase = 'trouble'; message = activeTrouble.message; }
    }
    const text = phase === 'connecting' ? (message || 'Connecting to game data mirror…')
      : phase === 'trouble' ? ('Connection problem: ' + message + ' Retrying…')
      : `Loading game data… ${percent}% (${done}/${total} chunks)`;
    return {
      phase, message, percent, done, total, bytes, totalBytes,
      cached: stats ? stats.cachedCount : 0,
      active: archive ? archive.pending.size : 0,
      speed,
      eta: speed > 0 && done < total ? Math.max(0, (totalBytes - bytes) / speed) : 0,
      text,
    };
  }

  function emitChunks(phase, message) {
    if (!chunkArchiveRef) {
      emit({ phase, message, text: message, percent: 0, done: 0, total: 0, bytes: 0, totalBytes: 0, cached: 0, active: 0, speed: 0, eta: 0 });
      return;
    }
    emit(chunkSnapshot(phase, message));
  }

  function phaseFor(archive) {
    return archive.stats.resolved.size === archive.parts.length ? 'ready' : 'data';
  }

  function markResolved(archive, index, size, fromCache) {
    const stats = archive.stats;
    if (!stats) return;
    // Chunks evicted from the in-memory LRU can be resolved again later; only count each index once.
    if (!stats.resolved.has(index)) {
      stats.resolved.add(index);
      stats.resolvedBytes += size;
      if (fromCache) stats.cachedCount++;
    }
    emitChunks(phaseFor(archive));
  }

  /* ------------------------------------------------------------- mirrors */

  const sourceState = new Map();

  function orderedBases(bases) {
    const now = Date.now();
    const rank = base => {
      const state = sourceState.get(base);
      return state && state.degradedUntil > now ? 1 : 0;
    };
    // Stable sort: healthy mirrors keep their configured order, degraded ones move to the back.
    return [...bases].sort((a, b) => rank(a) - rank(b));
  }

  function markSourceOk(base) {
    sourceState.set(base, { failures: 0, degradedUntil: 0 });
  }

  function markSourceFail(base) {
    const state = sourceState.get(base) || { failures: 0, degradedUntil: 0 };
    state.failures++;
    state.degradedUntil = Date.now() + Math.min(60000, 5000 * 2 ** Math.min(state.failures - 1, 4));
    sourceState.set(base, state);
  }

  async function sha256(bytes) {
    const hash = new Uint8Array(await crypto.subtle.digest('SHA-256', bytes));
    return Array.from(hash, value => value.toString(16).padStart(2, '0')).join('');
  }

  async function loadManifest(bases, validate, isChunks) {
    for (let round = 1; ; round++) {
      let lastError = null;
      for (const base of orderedBases(bases)) {
        const controller = new AbortController();
        const timer = setTimeout(() => controller.abort(), 20000);
        try {
          const response = await fetchFile(base + 'manifest.json', { cache: 'no-store', signal: controller.signal });
          // Upstream supports a local chunks/ folder when no chunks base is configured.
          if (response.status === 404 && isChunks && !chunksBases.length) return null;
          if (!response.ok) throw new Error(`HTTP ${response.status}`);
          const info = await response.json();
          validate(info);
          markSourceOk(base);
          info.url = base + 'manifest.json';
          return info;
        } catch (error) {
          lastError = error;
          markSourceFail(base);
          let host = base;
          try { host = new URL(base).host; } catch (x) {}
          console.warn(`[data] manifest from ${host}: ${describeError(error)}`);
        } finally {
          clearTimeout(timer);
        }
      }
      const wait = Math.min(8000, 1500 * round);
      const message = `${describeError(lastError)}; retrying in ${Math.round(wait / 1000)} s`;
      if (isChunks) emitChunks('connecting', `Connecting to game data mirror… (${message})`);
      else emit({ phase: 'connecting', message: `Connecting to game server… (${message})`, text: 'Connecting…' });
      await sleep(wait);
    }
  }

  function validateChunkManifest(info) {
    if (!info || info.version !== 1 || !Number.isSafeInteger(info.totalSize) || info.totalSize <= 0 ||
        !Number.isSafeInteger(info.chunkSize) || info.chunkSize <= 0 || !Array.isArray(info.parts) ||
        info.parts.length !== Math.ceil(info.totalSize / info.chunkSize)) {
      throw new Error('invalid chunk manifest');
    }
    info.parts.forEach((part, index) => {
      if (part.file !== `postal2-${String(index).padStart(4, '0')}.part` ||
          part.size !== Math.min(info.chunkSize, info.totalSize - index * info.chunkSize) ||
          !/^[a-f0-9]{64}$/.test(part.sha256)) throw new Error(`invalid chunk ${index}`);
    });
  }

  function validateRuntimeManifest(info) {
    if (!info || info.version !== 1 || !Number.isSafeInteger(info.chunkSize) || info.chunkSize <= 0 || !info.files) {
      throw new Error('invalid runtime manifest');
    }
    for (const [file, prefix] of [['postal2.wasm', 'postal2-wasm'], ['postal2-image.bin', 'postal2-image']]) {
      const asset = info.files[file];
      if (!asset || !Number.isSafeInteger(asset.size) || asset.size <= 0 ||
          !/^[a-f0-9]{64}$/.test(asset.sha256) || !Array.isArray(asset.parts) ||
          asset.parts.length !== Math.ceil(asset.size / info.chunkSize)) throw new Error(`invalid runtime asset: ${file}`);
      asset.parts.forEach((part, index) => {
        if (part.file !== `${prefix}-${String(index).padStart(4, '0')}.part` ||
            part.size !== Math.min(info.chunkSize, asset.size - index * info.chunkSize) ||
            !/^[a-f0-9]{64}$/.test(part.sha256)) throw new Error(`invalid runtime part: ${file} ${index}`);
      });
    }
  }

  /* ------------------------------------------------------------ archives */

  function makeArchive(manifest, bases, isChunks, chunkSize, cacheName) {
    return {
      isChunks, bases, parts: manifest.parts, totalSize: manifest.totalSize, chunkSize, cacheName,
      keys: manifest.parts.map(part => new URL(
        `__postal2-${isChunks ? 'chunk' : 'runtime'}-cache__/${part.file}?size=${part.size}&sha=${part.sha256}`,
        baseHref).href),
      memory: new Map(), pending: new Map(), trouble: new Map(), verified: new Set(),
      slots: 0, queue: [], lastChunk: undefined,
      stats: isChunks ? { resolved: new Set(), resolvedBytes: 0, cachedCount: 0, netStartedAt: 0, netBytes: 0, netSamples: [] } : null,
    };
  }

  let chunkArchivePromise = null;
  function chunkArchive() {
    if (!chunkArchivePromise) {
      chunkArchivePromise = (async () => {
        if (!chunksBases.length) emitChunks('connecting', 'Connecting to game data…');
        const bases = chunksBases.length ? chunksBases : [new URL('chunks/', baseHref).href];
        const info = await loadManifest(bases, validateChunkManifest, true);
        if (!info) return null;
        const archive = makeArchive(info, bases, true, info.chunkSize, CHUNK_CACHE);
        chunkArchiveRef = archive;
        emitChunks('data');
        return archive;
      })();
      chunkArchivePromise.catch(() => { chunkArchivePromise = null; });
    }
    return chunkArchivePromise;
  }

  const runtimeArchives = new Map();
  function runtimeArchive(name) {
    if (!runtimeArchives.has(name)) {
      const task = (async () => {
        const bases = [new URL(runtimeBase, baseHref).href.replace(/\/?$/, '/')];
        const info = await loadManifest(bases, validateRuntimeManifest, false);
        const asset = info?.files?.[name];
        if (!asset) throw new Error(`runtime manifest is missing ${name}`);
        return makeArchive({ parts: asset.parts, totalSize: asset.size }, bases, false, info.chunkSize, RUNTIME_CACHE);
      })();
      runtimeArchives.set(name, task);
      task.catch(() => runtimeArchives.delete(name));
    }
    return runtimeArchives.get(name);
  }

  /* ---------------------------------------------------------- downloading */

  async function fetchPart(part, base, firstTry) {
    const url = base + part.file;
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), PART_TIMEOUT_MS);
    try {
      let response;
      try {
        // Chunk URLs never change (commit-pinned), so let the browser's HTTP cache help when a
        // chunk is requested again after leaving the in-memory LRU. Retries bypass it.
        response = await fetchFile(url, { cache: firstTry ? 'default' : 'no-store', signal: controller.signal });
      } catch (error) {
        const wrapped = new Error(describeError(error));
        wrapped.mirror = true;
        throw wrapped;
      }
      if (!response.ok) {
        let detail = '';
        try {
          if ((response.headers.get('Content-Type') || '').includes('text/plain')) {
            detail = ': ' + (await response.text()).replace(/\s+/g, ' ').slice(0, 140);
          }
        } catch (error) {}
        const wrapped = new Error(`HTTP ${response.status}${detail}`);
        wrapped.status = response.status;
        // 4xx answers are specific to this file (CDN limits, missing file): try another mirror
        // for this chunk, but do not mark the whole mirror as slow/down.
        wrapped.mirror = !(response.status === 403 || response.status === 404 || response.status === 410);
        throw wrapped;
      }
      let buffer;
      try {
        buffer = await response.arrayBuffer();
      } catch (error) {
        const wrapped = new Error(describeError(error));
        wrapped.mirror = true;
        throw wrapped;
      }
      const bytes = new Uint8Array(buffer);
      if (bytes.length !== part.size) {
        const wrapped = new Error(`incomplete chunk (${bytes.length}/${part.size} bytes)`);
        wrapped.mirror = true;
        throw wrapped;
      }
      if (globalThis.crypto?.subtle && part.sha256 && await sha256(bytes) !== part.sha256) {
        const wrapped = new Error('checksum mismatch');
        wrapped.mirror = true;
        throw wrapped;
      }
      return bytes;
    } finally {
      clearTimeout(timer);
    }
  }

  // Retries across all mirrors until the chunk arrives. Transient network errors never
  // reach the game engine, so a short outage only pauses the loading status.
  async function downloadPart(archive, part) {
    let firstTry = true;
    for (let round = 1; ; round++) {
      let lastError = null;
      for (const base of orderedBases(archive.bases)) {
        try {
          const bytes = await fetchPart(part, base, firstTry);
          markSourceOk(base);
          archive.trouble.delete(part.file);
          return bytes;
        } catch (error) {
          lastError = error;
          if (error.mirror !== false) markSourceFail(base);
          let host = base;
          try { host = new URL(base).host; } catch (x) {}
          console.warn(`[data] ${part.file} from ${host}: ${describeError(error)}`);
        }
        firstTry = false; // this chunk failed somewhere: bypass HTTP cache from now on
      }
      firstTry = false;
      const wait = Math.min(10000, 1500 * round);
      const message = `${part.file}: ${describeError(lastError)} — retrying in ${Math.round(wait / 1000)} s (attempt ${round + 1})`;
      archive.trouble.set(part.file, { message, until: Date.now() + wait + 4000 });
      if (archive.isChunks) emitChunks('trouble', message);
      else emit({ phase: 'trouble', message, text: 'Connection problem: ' + message });
      await sleep(wait);
    }
  }

  function acquireSlot(archive) {
    if (archive.slots >= MAX_DOWNLOADS) return new Promise(resolve => archive.queue.push(resolve));
    archive.slots++;
    return Promise.resolve();
  }

  function releaseSlot(archive) {
    if (archive.queue.length) archive.queue.shift()();
    else archive.slots--;
  }

  function remember(archive, key, bytes) {
    archive.memory.delete(key);
    archive.memory.set(key, bytes);
    while (archive.memory.size > CACHE_PARTS) archive.memory.delete(archive.memory.keys().next().value);
  }

  function partBytes(archive, index) {
    const part = archive.parts[index], key = archive.keys[index];
    const hot = archive.memory.get(key);
    if (hot) {
      archive.memory.delete(key);
      archive.memory.set(key, hot);
      return Promise.resolve(hot);
    }
    let task = archive.pending.get(key);
    if (!task) {
      task = (async () => {
        // 1) Already downloaded during an earlier visit.
        const saved = await cacheRead(archive.cacheName, key);
        if (saved && saved.length === part.size) {
          let intact = archive.verified.has(index);
          if (!intact && globalThis.crypto?.subtle && part.sha256) {
            intact = await sha256(saved) === part.sha256;
          } else if (!intact) {
            intact = true;
          }
          if (intact) {
            archive.verified.add(index);
            remember(archive, key, saved);
            markResolved(archive, index, saved.length, true);
            return saved;
          }
        }
        if (saved) cacheDelete(archive.cacheName, key);

        // 2) Download from a mirror (queued to limit parallelism).
        await acquireSlot(archive);
        try {
          if (archive.stats && !archive.stats.netStartedAt) archive.stats.netStartedAt = Date.now();
          const bytes = await downloadPart(archive, part);
          await cacheWrite(archive.cacheName, key, bytes);
          archive.verified.add(index);
          remember(archive, key, bytes);
          if (archive.stats) {
            archive.stats.netBytes += bytes.length;
            archive.stats.netSamples.push({ at: Date.now(), bytes: archive.stats.netBytes });
          }
          markResolved(archive, index, bytes.length, false);
          return bytes;
        } finally {
          releaseSlot(archive);
        }
      })();
      archive.pending.set(key, task);
      const settle = () => {
        archive.pending.delete(key);
        if (archive.isChunks && archive.pending.size === 0) emitChunks(phaseFor(archive));
      };
      task.then(settle, settle);
      task.catch(() => {});
      if (archive.stats) emitChunks(phaseFor(archive));
    }
    return task;
  }

  function prefetch(archive, index) {
    if (!archive.isChunks) return;
    const last = Math.min(index + PREFETCH_AHEAD, archive.parts.length - 1);
    for (let next = index + 1; next <= last; next++) partBytes(archive, next).catch(() => {});
  }

  // Prefetch only when the engine is moving forward through the archive one chunk at a
  // time (initial streaming); random block reads should not pull unrelated chunks.
  function noteAccess(archive, index) {
    if (!archive.isChunks) return;
    const previous = archive.lastChunk;
    archive.lastChunk = index;
    if (previous === undefined || index === previous + 1) prefetch(archive, index);
  }

  async function read(archive, start, end) {
    const result = new Uint8Array(end - start + 1);
    for (let offset = start; offset <= end;) {
      const index = Math.floor(offset / archive.chunkSize), within = offset % archive.chunkSize;
      noteAccess(archive, index);
      const bytes = await partBytes(archive, index);
      const count = Math.min(end - offset + 1, bytes.length - within);
      result.set(bytes.subarray(within, within + count), offset - start);
      offset += count;
    }
    return result;
  }

  /* --------------------------------------------------------- fetch shim */

  globalThis.postal2DataFetch = async (input, init = {}) => {
    const url = new URL(typeof input === 'string' || input instanceof URL ? input : input.url, baseHref);
    const name = url.pathname.slice(url.pathname.lastIndexOf('/') + 1);
    const runtime = !!runtimeBase && (name === 'postal2.wasm' || name === 'postal2-image.bin');
    if (!runtime && name !== 'postal2.data') return fetchFile(input, init);
    const archive = runtime ? await runtimeArchive(name) : await chunkArchive();
    if (!archive) return new Response(null, { status: 404 });
    const method = (init.method || (input instanceof Request ? input.method : 'GET')).toUpperCase();
    const headers = new Headers({
      'Content-Type': runtime && name === 'postal2.wasm' ? 'application/wasm' : 'application/octet-stream',
      'Accept-Ranges': 'bytes',
    });
    if (method === 'HEAD') {
      headers.set('Content-Length', String(archive.totalSize));
      return new Response(null, { status: 200, headers });
    }
    if (method !== 'GET') return new Response(null, { status: 405 });
    const requestHeaders = new Headers(init.headers || (input instanceof Request ? input.headers : undefined));
    const range = requestHeaders.get('Range');
    if (!range) {
      let index = 0;
      headers.set('Content-Length', String(archive.totalSize));
      const body = new ReadableStream({ async pull(controller) {
        if (index === archive.parts.length) { controller.close(); return; }
        const current = index++;
        try {
          noteAccess(archive, current);
          controller.enqueue(await partBytes(archive, current));
        } catch (error) {
          console.error('[data] Stream failed: ' + describeError(error));
          controller.error(error);
        }
      }});
      return new Response(body, { status: 200, headers });
    }
    const match = /^bytes=(\d*)-(\d*)$/.exec(range.trim());
    let start = 0, end = -1;
    if (match && (match[1] || match[2])) {
      start = match[1] ? Number(match[1]) : Math.max(0, archive.totalSize - Number(match[2]));
      end = match[1] ? (match[2] ? Math.min(archive.totalSize - 1, Number(match[2])) : archive.totalSize - 1) : archive.totalSize - 1;
    }
    if (!Number.isSafeInteger(start) || !Number.isSafeInteger(end) || start > end || start >= archive.totalSize) {
      headers.set('Content-Range', `bytes */${archive.totalSize}`);
      return new Response(null, { status: 416, headers });
    }
    const bytes = await read(archive, start, end);
    headers.set('Content-Length', String(bytes.length));
    headers.set('Content-Range', `bytes ${start}-${end}/${archive.totalSize}`);
    return new Response(bytes, { status: 206, headers });
  };
})();
