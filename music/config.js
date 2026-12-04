const DB_CONFIG = {
    // The DB is shipped as .xz (~24 MB; ≈125 MB decompressed), built by
    // `xz --lzma2=preset=9e,dict=32MiB` (see mdb.py checkpoint / `just
    // db-refresh`). That's ~half the size of the gzip it replaced. GitHub
    // Pages can't set Content-Encoding for it, so it's decoded in the browser
    // with the vendored xz-decompress wasm (/js/xz-decompress.min.js).
    //
    // Fetch + decode run in db-worker.js, not here: the wasm decoder is
    // synchronous, and on the main thread it blocks painting so the progress
    // bar freezes. The worker reports compressed-bytes progress instead.
    fetchDatabase(onProgress) {
        return new Promise((resolve, reject) => {
            const lib = document.querySelector('script[src*="xz-decompress"]');
            if (!lib) { reject(new Error('xz-decompress script tag missing')); return; }

            const worker = new Worker('db-worker.js');
            worker.onmessage = ({ data }) => {
                if (data.type === 'progress') {
                    if (typeof onProgress === 'function') {
                        onProgress(Math.min(data.loaded / data.total, 1), data.loaded, data.total);
                    }
                    return;
                }
                worker.terminate();
                if (data.type === 'done') resolve(data.buffer);
                else reject(new Error(data.message));
            };
            worker.onerror = (e) => {
                worker.terminate();
                reject(new Error(e.message || 'Database worker failed'));
            };
            worker.postMessage({
                dbUrl: new URL('master_prod.sqlite.xz', document.baseURI).href,
                libUrl: lib.src,
            });
        });
    },
};
