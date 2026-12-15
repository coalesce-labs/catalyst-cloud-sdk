// ndjson.ts — CTC-2132. Extracted verbatim from src/replica/catalyst-replica.ts (was module-private
// there) so the tenant client's `/changes` NDJSON stream and the replica's `/snapshot` seed share one
// implementation instead of two copies drifting apart. A leaf module: no import from `./replica/`.

/**
 * Iterate an NDJSON Response as non-blank lines. Streams `response.body` (chunked + partial-line
 * buffered) when present — the production path that never buffers the whole snapshot; falls back to a
 * buffered `await res.text()` when the body is absent (e.g. a test fetch stand-in).
 *
 * Cancellation (CTC-281): `opts.signal` bounds the read loop — on abort the reader is cancelled, which
 * settles a pending `read()` promptly ({done:true}) EVEN when the Response was never wired to the
 * signal (injected fetch stand-ins), and the loop then throws the abort reason. The `finally` ALWAYS
 * cancels the reader: an abnormal exit in the CALLER (a JSON.parse throw, a closed-engine throw)
 * previously ended the generator with the body still locked, leaving the connection referenced —
 * a leaked handle that held process exit hostage after close(). `opts.onProgress` fires per chunk
 * (the seed's idle-deadline refund).
 */
const isBlankLine = (line: string): boolean => !/[^ \t\r]/.test(line);

export async function* iterateNdjson(
  res: Response,
  opts?: { signal?: AbortSignal; onProgress?: () => void },
): AsyncGenerator<string> {
  const signal = opts?.signal;
  const throwIfAborted = (): void => {
    if (!signal?.aborted) return;
    throw signal.reason instanceof Error ? signal.reason : new Error("snapshot read aborted");
  };
  const body = res.body;
  if (body && typeof body.getReader === "function") {
    const reader = body.getReader();
    let cancelPromise: Promise<void> | null = null;
    const cancelOnce = (): Promise<void> => {
      if (cancelPromise === null) cancelPromise = reader.cancel();
      return cancelPromise;
    };
    const onAbort = (): void => {
      // Keep the FIRST cancellation promise: a later reader.cancel() can resolve immediately after
      // cancellation has begun, while the stream source is still awaiting its own cleanup.
      void cancelOnce().catch(() => {});
    };
    if (signal) {
      if (signal.aborted) onAbort();
      else signal.addEventListener("abort", onAbort, { once: true });
    }
    const decoder = new TextDecoder();
    let buf = "";
    try {
      for (;;) {
        const { done, value } = await reader.read();
        throwIfAborted(); // an abort settles read() via cancel — surface it as an error, not EOF
        if (done) break;
        opts?.onProgress?.();
        buf += decoder.decode(value, { stream: true });
        let nl: number;
        while ((nl = buf.indexOf("\n")) >= 0) {
          const line = buf.slice(0, nl);
          buf = buf.slice(nl + 1);
          if (!isBlankLine(line)) yield line;
        }
      }
      buf += decoder.decode();
      if (buf.length > 0) {
        for (const line of buf.split("\n")) if (!isBlankLine(line)) yield line;
      }
    } finally {
      signal?.removeEventListener("abort", onAbort);
      // Join that same first cancellation (including its failure) before the generator settles.
      // Shutdown callers rely on this acknowledgement before closing the engine or releasing lock.
      await cancelOnce();
    }
    return;
  }
  const text = await res.text();
  throwIfAborted();
  for (const line of text.split("\n")) if (!isBlankLine(line)) yield line;
}
