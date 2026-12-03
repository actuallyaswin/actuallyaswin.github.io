// Index of every canonical album list (RS500, Apple Music 100, etc.),
// grouped by publication — AOTY's own lists page groups this way, and it
// scales far better than one flat grid once there are a dozen+ lists.
// Lists with no publication (or publication:'other') fall into a trailing
// "Other" group, mirroring AOTY's "Miscellaneous Lists" catch-all.
const ViewLists = (() => {
    let _db = null;

    // Display name + icon for each known `canonical_lists.publication`
    // value. A publication with no entry here still renders (falls back to
    // a generic label, no icon) rather than disappearing — this map only
    // controls presentation, not which lists exist.
    const PUBLICATIONS = {
        rollingstone:  { name: 'Rolling Stone', icon: 'images/publications/rollingstone.svg' },
        pitchfork:     { name: 'Pitchfork',     icon: 'images/publications/pitchfork.svg' },
        theguardian:   { name: 'The Guardian',  icon: 'images/publications/theguardian.svg' },
        npr:           { name: 'NPR Music',     icon: 'images/publications/npr.svg' },
        complex:       { name: 'Complex',       icon: 'images/publications/complex.svg' },
        theneedledrop: { name: 'theneedledrop', icon: 'images/publications/theneedledrop.svg' },
        'apple-music': { name: 'Apple Music' },
        aoty:          { name: 'Album of the Year' },
        nme:           { name: 'NME' },
    };
    const OTHER_KEY = 'other';
    const OTHER_LABEL = 'Other';

    function _cache(key) {
        const res = _db.exec('SELECT value_json FROM stats_cache WHERE key = ?', [key])[0];
        return res ? JSON.parse(res.values[0][0]) : null;
    }

    function _groupLists(lists) {
        const groups = new Map();
        for (const lst of lists) {
            const pub = lst.publication && lst.publication !== OTHER_KEY ? lst.publication : OTHER_KEY;
            if (!groups.has(pub)) groups.set(pub, []);
            groups.get(pub).push(lst);
        }
        // Publications A-Z with "Other" last (AOTY's own pattern). Within a
        // publication: all-time lists A-Z, then annual lists newest year first.
        const label = l => (l.short_name || l.name);
        const year = l => parseInt((l.id.match(/(\d{4})$/) || [])[1], 10) || 0;
        const order = (a, b) => {
            const aa = a.list_type === 'annual', ba = b.list_type === 'annual';
            if (aa !== ba) return aa ? 1 : -1;
            return aa ? year(b) - year(a) : label(a).localeCompare(label(b));
        };
        const keys = [...groups.keys()].filter(k => k !== OTHER_KEY)
            .sort((a, b) => (PUBLICATIONS[a]?.name || a).localeCompare(PUBLICATIONS[b]?.name || b));
        if (groups.has(OTHER_KEY)) keys.push(OTHER_KEY);
        return keys.map(key => ({ key, lists: groups.get(key).sort(order) }));
    }

    // One ledger row per list: stats-page typography (.bar-code/.bar-count/
    // .bar-pct), a hairline rule underneath with a slightly thicker fill.
    function _listRowHtml(lst) {
        const pct = lst.total ? Math.round((lst.heard / lst.total) * 100) : 0;
        const label = lst.short_name || lst.name;
        return `
            <a class="ledger-row" href="?view=list&id=${encodeURIComponent(lst.id)}"
               aria-label="View all ${escapeHtml(label)} albums" title="${escapeHtml(lst.name)}">
                <span class="bar-code">${escapeHtml(label)}</span>
                <span class="bar-count">${lst.heard}/${lst.total}</span>
                <span class="bar-pct">${pct}%</span>
                <span class="ledger-rule"><span class="ledger-fill" style="width:${pct}%"></span></span>
            </a>`;
    }

    function _groupHtml({ key, lists }) {
        const pub = PUBLICATIONS[key];
        const name = pub?.name || (key === OTHER_KEY ? OTHER_LABEL : key);
        const iconHtml = pub?.icon
            ? `<span class="pub-group-icon" style="-webkit-mask-image:url('${pub.icon}');mask-image:url('${pub.icon}')"></span>`
            : '';
        return `
            <section class="pub-group">
                <div class="pub-group-header">
                    ${iconHtml}
                    <h2 class="pub-group-title">${escapeHtml(name)}</h2>
                    <span class="pub-group-count">${lists.length}</span>
                </div>
                <div class="ledger-columns">
                    ${lists.map(_listRowHtml).join('')}
                </div>
            </section>`;
    }

    // Single-list publications (and everything in "Other") get no header of
    // their own: they float to the top as one headerless two-column block
    // (labels like "Apple Music 100" already name the publication).
    // Multi-list publications keep their headed groups below.
    function _groupsHtml(groups) {
        // "Other" has no shelf of its own: its lists join the headerless block.
        const floats = g => g.lists.length === 1 || g.key === OTHER_KEY;
        const solo = groups.filter(floats).flatMap(g => g.lists);
        const multi = groups.filter(g => !floats(g));
        solo.sort((a, b) => (a.short_name || a.name).localeCompare(b.short_name || b.name));
        const soloHtml = solo.length
            ? `<section class="pub-group pub-group-solo"><div class="ledger-columns">${solo.map(_listRowHtml).join('')}</div></section>`
            : '';
        return soloHtml + multi.map(_groupHtml).join('');
    }

    function mount(container, db, params) {
        _db = db;
        setPageTitle('Lists');

        const lists = _cache('canonicalLists') || [];
        const groups = _groupLists(lists);
        const totalLists = lists.length;
        const totalAlbums = lists.reduce((s, l) => s + l.total, 0);
        const totalHeard = lists.reduce((s, l) => s + l.heard, 0);

        container.innerHTML = `
            <header>
                <nav class="genre-breadcrumb">
                    <a href="?" class="bc-home"><i data-lucide="home"></i></a>
                    <i data-lucide="chevron-right" class="bc-sep"></i>
                    <span class="bc-current">Lists</span>
                </nav>
                <h1>Lists</h1>
                <p class="subtitle">${formatNumber(totalLists)} curated album rankings · ${formatNumber(totalHeard)} of ${formatNumber(totalAlbums)} albums heard</p>
            </header>

            ${groups.length ? _groupsHtml(groups) : `
                <div class="empty-state">
                    <i data-lucide="list" class="app-error-icon"></i>
                    <div class="empty-state-title">No lists yet</div>
                    <p class="empty-state-hint">Run <code>mdb.py list import-csv</code> to add one.</p>
                </div>`}

            <footer>
                <p>Powered by <a href="https://github.com/sql-js/sql.js" target="_blank">sql.js</a></p>
            </footer>
        `;

        lucide.createIcons({ el: container });
    }

    function unmount() {}

    return { mount, unmount };
})();
