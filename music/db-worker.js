// Fetches + xz-decodes the prod DB off the main thread. The wasm decoder is
// synchronous, so on the main thread it starves painting and the progress bar
// freezes (seen in Firefox). Here it can run flat out while the page stays
// responsive; the finished buffer is transferred back without a copy.
//
// Protocol (see DB_CONFIG.fetchDatabase in config.js):
//   in:  { dbUrl, libUrl }
//   out: { type: 'progress', loaded, total } | { type: 'done', buffer } | { type: 'error', message }
self.onmessage = async ({ data: { dbUrl, libUrl } }) => {
    try {
        importScripts(libUrl);
        const { XzReadableStream } = self['xz-decompress'];

        const res = await fetch(dbUrl);
        if (!res.ok) throw new Error(`Failed to load database: ${res.status} ${res.statusText}`);

        // Content-Length is the *compressed* size; approximate when the header
        // is missing (e.g. chunked transfer) so the bar still moves.
        const total = Number(res.headers.get('content-length')) || 24_500_000;
        let loaded = 0;
        const counted = res.body.pipeThrough(new TransformStream({
            transform(chunk, controller) {
                loaded += chunk.byteLength;
                self.postMessage({ type: 'progress', loaded, total });
                controller.enqueue(chunk);
            },
        }));

        const buffer = await new Response(new XzReadableStream(counted)).arrayBuffer();
        self.postMessage({ type: 'done', buffer }, [buffer]);
    } catch (err) {
        self.postMessage({ type: 'error', message: String((err && err.message) || err) });
    }
};
