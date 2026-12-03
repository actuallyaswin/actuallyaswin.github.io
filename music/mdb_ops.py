"""mdb_ops — Database infrastructure for master.sqlite."""

import difflib
import os
import random
import re
import sqlite3
import time
import unicodedata
from contextlib import contextmanager

from mdb_strings import (
    resolve_title,
    ascii_key,
    normalize_text,
    normalize_upc,
    _should_update_date,
    is_soundtrack_title,
    _base_title,
    mb_key as _mb_key,
    clean_key as _clean_key,
)

# ── Paths ─────────────────────────────────────────────────────────────────────

_DIR    = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.path.join(_DIR, 'master.sqlite')

# ── external_links enum constants ─────────────────────────────────────────────

# entity_type: artist
EL_ARTIST  = 0
# entity_type: release
EL_RELEASE = 1
# entity_type: track
EL_TRACK   = 2

EL_SVC_WIKIPEDIA   = 0
EL_SVC_MUSICBRAINZ = 1
EL_SVC_SPOTIFY     = 2
EL_SVC_APPLE_MUSIC = 3
EL_SVC_DEEZER      = 4
EL_SVC_TIDAL       = 5
EL_SVC_BANDCAMP    = 6
EL_SVC_BEATPORT    = 7
# link_value = slug (e.g. 'Bad-bunny'), used for hrefs
EL_SVC_GENIUS      = 8
# link_value = integer ID (e.g. '690350'), used for API calls
EL_SVC_GENIUS_ID   = 9
# link_value = Discogs release/artist integer ID
EL_SVC_DISCOGS     = 10
# link_value = full RateYourMusic artist/release URL
EL_SVC_RYM              = 11
# link_value = full ra.co dj/artist URL
EL_SVC_RESIDENT_ADVISOR = 12
# link_value = full traxsource.com track/artist URL
EL_SVC_TRAXSOURCE       = 13
# link_value = full soundcloud.com profile/track URL (unofficial/free releases)
EL_SVC_SOUNDCLOUD       = 14

# ── ULID / slug ────────────────────────────────────────────────────────────────

_ULID_CHARS = '0123456789ABCDEFGHJKMNPQRSTVWXYZ'


def new_ulid() -> str:
    t = int(time.time() * 1000)
    ts = ''
    for _ in range(10):
        ts = _ULID_CHARS[t % 32] + ts
        t //= 32
    return ts + ''.join(random.choices(_ULID_CHARS, k=16))


def slugify(text: str) -> str:
    text = unicodedata.normalize('NFKD', text).encode('ascii', 'ignore').decode('ascii')
    text = re.sub(r"'", '', text.lower())
    return re.sub(r'[^a-z0-9]+', '-', text).strip('-')


def latin_slug_base(name: str, mbid: 'str | None' = None) -> str:
    """slugify(name), with a romanization fallback for non-Latin names (CJK, Cyrillic,
    Hebrew, etc. all NFKD-strip to empty). Tries a MusicBrainz sort-name/alias lookup;
    falls back to the empty string (caller decides what to do) if nothing is found."""
    base = slugify(name)
    if base:
        return base
    try:
        from mdb_apis import _mb_get
        mbid_local = mbid
        if not mbid_local:
            data = _mb_get('/artist', {'query': name, 'limit': 5})
            for cand in data.get('artists', []):
                if cand.get('name') == name:
                    mbid_local = cand.get('id')
                    break
        if mbid_local:
            data = _mb_get(f'/artist/{mbid_local}', {'inc': 'aliases'})
            aliases = data.get('aliases', []) or []
            primary_en = [a.get('name') for a in aliases if a.get('locale') == 'en' and a.get('primary')]
            en_aliases  = [a.get('name') for a in aliases if a.get('locale') == 'en']
            all_aliases = [a.get('name') for a in aliases]
            sort_name   = data.get('sort-name')
            if sort_name and ',' in sort_name:
                # MB sort-names are "Last, First" — reverse to natural reading order.
                last, _, first = sort_name.partition(',')
                sort_name = f'{first.strip()} {last.strip()}'
            candidates = primary_en + en_aliases + all_aliases + [sort_name]
            for c in candidates:
                if c:
                    cand_slug = slugify(c)
                    if cand_slug:
                        return cand_slug
    except Exception:
        pass
    return ''


def latin_release_slug_base(title: str, mbid: 'str | None' = None) -> str:
    """Like latin_slug_base, but for release titles — tries a MusicBrainz release-group
    alias/title lookup (English locale preferred) when slugify(title) is empty."""
    base = slugify(title)
    if base:
        return base
    try:
        from mdb_apis import _mb_get
        rgid = None
        if mbid:
            data = _mb_get(f'/release/{mbid}', {'inc': 'release-groups'})
            rgid = (data.get('release-group') or {}).get('id')
        if not rgid:
            data = _mb_get('/release-group', {'query': title, 'limit': 5})
            for cand in data.get('release-groups', []):
                if cand.get('title') == title:
                    rgid = cand.get('id')
                    break
        if rgid:
            data = _mb_get(f'/release-group/{rgid}', {'inc': 'aliases'})
            aliases = data.get('aliases', []) or []
            primary_en  = [a.get('name') for a in aliases if a.get('locale') == 'en' and a.get('primary')]
            en_aliases  = [a.get('name') for a in aliases if a.get('locale') == 'en']
            all_aliases = [a.get('name') for a in aliases]
            candidates = primary_en + en_aliases + all_aliases + [data.get('title')]
            for c in candidates:
                if c:
                    cand_slug = slugify(c)
                    if cand_slug:
                        return cand_slug
    except Exception:
        pass
    return ''


def unique_slug(base: str, existing: set, fallback: str = 'artist') -> str:
    if not base:
        # No Latin-derivable slug at all — use a short descriptive fallback instead of a
        # bare, sequentially-incrementing "-2"/"-3" that reveals nothing about the entity.
        base = fallback
    slug, n = base, 2
    while slug in existing:
        slug = f'{base}-{n}'
        n += 1
    return slug


def release_slug(cur, title: str, primary_artist_id: 'str | None', year: 'int | None' = None,
                 mbid: 'str | None' = None) -> str:
    """Globally unique release slug. A bare title slug is used only while no other
    artist's release shares that title or slug; otherwise it is prefixed with the
    artist slug ('2pac-greatest-hits'). Titles with no Latin letters use
    '{artist}-{year}'. Same-artist clashes fall back to a numeric suffix."""
    base = latin_release_slug_base(title, mbid=mbid)
    existing = {r[0] for r in cur.execute('SELECT slug FROM releases').fetchall()}
    contested = bool(base) and (
        base in existing or cur.execute(
            'SELECT 1 FROM releases WHERE lower(title) = lower(?) AND primary_artist_id IS NOT ? LIMIT 1',
            (title, primary_artist_id)).fetchone())
    if base and not contested:
        return base
    row = cur.execute('SELECT slug FROM artists WHERE id = ?', (primary_artist_id,)).fetchone()
    aslug = (row[0] if row and row[0] else 'various')
    return unique_slug(f"{aslug}-{base or year or 'release'}", existing, fallback='release')


# ── .env ──────────────────────────────────────────────────────────────────────

def load_dotenv() -> None:
    """Load key=value pairs from music/.env into os.environ (no-op if absent)."""
    try:
        with open(os.path.join(_DIR, '.env')) as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith('#') or '=' not in line:
                    continue
                k, _, v = line.partition('=')
                v = v.strip().strip('"\'')
                for marker in (' #', ' //'):
                    idx = v.find(marker)
                    if idx != -1:
                        v = v[:idx].strip().strip('"\'')
                os.environ.setdefault(k.strip(), v)
    except FileNotFoundError:
        pass


# ── Schema ─────────────────────────────────────────────────────────────────────

SCHEMA = """
CREATE TABLE IF NOT EXISTS artists (
    id             TEXT PRIMARY KEY,
    slug           TEXT UNIQUE,
    name           TEXT NOT NULL,
    sort_name      TEXT,
    spotify_id     TEXT UNIQUE,
    mbid           TEXT UNIQUE,
    image_url      TEXT,
    image_source   TEXT,
    country        TEXT,
    formed_year    INTEGER,
    disbanded_year INTEGER,
    bio            TEXT,
    hidden         INTEGER NOT NULL DEFAULT 0,
    notes          TEXT,
    created_at     INTEGER,
    updated_at     INTEGER,
    aoty_id        INTEGER,
    aoty_url       TEXT,
    type           TEXT,
    gender         TEXT,
    disambiguation TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS artists_aoty_id ON artists(aoty_id) WHERE aoty_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS artists_slug    ON artists(slug)    WHERE slug    IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS releases_slug_uniq ON releases(slug);
CREATE TABLE IF NOT EXISTS artist_aliases (
    artist_id  TEXT NOT NULL REFERENCES artists(id) ON DELETE CASCADE,
    alias      TEXT NOT NULL,
    alias_type TEXT CHECK(alias_type IN ('past_name', 'native_script', 'common')) NOT NULL DEFAULT 'common',
    language   TEXT,
    source     TEXT CHECK(source IN ('musicbrainz', 'lastfm', 'manual')) NOT NULL DEFAULT 'manual',
    sort_order INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (artist_id, alias)
);
CREATE INDEX IF NOT EXISTS artist_aliases_lower ON artist_aliases (lower(alias));
CREATE TABLE IF NOT EXISTS artist_relations (
    from_artist_id TEXT NOT NULL REFERENCES artists(id) ON DELETE CASCADE,
    to_artist_id   TEXT NOT NULL REFERENCES artists(id) ON DELETE CASCADE,
    relation_type  TEXT NOT NULL CHECK(relation_type IN ('member', 'collaboration', 'side_project')),
    source         TEXT CHECK(source IN ('musicbrainz', 'manual')) NOT NULL DEFAULT 'manual',
    PRIMARY KEY (from_artist_id, to_artist_id, relation_type)
);
CREATE TABLE IF NOT EXISTS releases (
    id                 TEXT PRIMARY KEY,
    slug               TEXT NOT NULL,
    title              TEXT NOT NULL,
    primary_artist_id  TEXT REFERENCES artists(id),
    type               TEXT,
    type_secondary     TEXT,
    release_date       TEXT,
    release_year       INTEGER,
    date_source        TEXT,
    label              TEXT,
    spotify_id         TEXT UNIQUE,
    mbid               TEXT UNIQUE,
    release_group_mbid TEXT,
    apple_music_id     TEXT,
    aoty_id            INTEGER UNIQUE,
    aoty_url           TEXT,
    album_art_url      TEXT,
    album_art_source   TEXT,
    total_tracks       INTEGER,
    aoty_score_critic   INTEGER,
    aoty_score_user     REAL,
    aoty_ratings_critic INTEGER,
    aoty_ratings_user   INTEGER,
    hidden             INTEGER NOT NULL DEFAULT 0,
    notes              TEXT,
    created_at         INTEGER,
    updated_at         INTEGER,
    UNIQUE (primary_artist_id, slug)
);
CREATE TABLE IF NOT EXISTS release_aliases (
    release_id     TEXT NOT NULL REFERENCES releases(id) ON DELETE CASCADE,
    alias          TEXT NOT NULL,
    is_definitive  INTEGER NOT NULL DEFAULT 0,
    source         TEXT CHECK(source IN ('musicbrainz', 'manual')) NOT NULL DEFAULT 'manual',
    PRIMARY KEY (release_id, alias)
);
CREATE INDEX IF NOT EXISTS release_aliases_lower ON release_aliases (lower(alias));
CREATE TABLE IF NOT EXISTS track_aliases (
    track_id   TEXT NOT NULL REFERENCES tracks(id) ON DELETE CASCADE,
    alias      TEXT NOT NULL,
    alias_norm TEXT NOT NULL,
    alias_type TEXT NOT NULL DEFAULT 'common',
    language   TEXT,
    PRIMARY KEY (track_id, alias_norm)
);
CREATE INDEX IF NOT EXISTS track_aliases_norm ON track_aliases (alias_norm);
CREATE TABLE IF NOT EXISTS release_artists (
    release_id TEXT NOT NULL REFERENCES releases(id) ON DELETE CASCADE,
    artist_id  TEXT NOT NULL REFERENCES artists(id) ON DELETE CASCADE,
    role       TEXT NOT NULL DEFAULT 'main',
    PRIMARY KEY (release_id, artist_id)
);
CREATE TABLE IF NOT EXISTS tracks (
    id           TEXT PRIMARY KEY,
    title        TEXT NOT NULL,
    release_id   TEXT REFERENCES releases(id),
    track_number INTEGER,
    disc_number  INTEGER NOT NULL DEFAULT 1,
    duration_ms  INTEGER,
    is_explicit  INTEGER NOT NULL DEFAULT 0,
    spotify_id   TEXT UNIQUE,
    mbid         TEXT UNIQUE,
    isrc         TEXT,
    tempo_bpm    REAL,
    audio_features TEXT,
    mix_name     TEXT,
    musical_key  TEXT,
    beatport_genre TEXT,
    beatport_sub_genre TEXT,
    canonical_track_id  TEXT REFERENCES tracks(id),
    track_variant_type  TEXT,
    hidden       INTEGER NOT NULL DEFAULT 0,
    notes        TEXT,
    created_at   INTEGER,
    updated_at   INTEGER
);
CREATE INDEX IF NOT EXISTS idx_tracks_canonical
    ON tracks(canonical_track_id)
    WHERE canonical_track_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_tracks_language ON tracks(language);
CREATE TABLE IF NOT EXISTS track_artists (
    track_id  TEXT NOT NULL REFERENCES tracks(id) ON DELETE CASCADE,
    artist_id TEXT NOT NULL REFERENCES artists(id) ON DELETE CASCADE,
    role      TEXT NOT NULL DEFAULT 'main',
    PRIMARY KEY (track_id, artist_id, role)
);
CREATE INDEX IF NOT EXISTS idx_track_artists_artist_role ON track_artists(artist_id, role);
CREATE TABLE IF NOT EXISTS genres (
    aoty_id INTEGER PRIMARY KEY,
    name    TEXT NOT NULL UNIQUE,
    slug    TEXT NOT NULL UNIQUE
);
CREATE TABLE IF NOT EXISTS release_genres (
    release_id    TEXT    NOT NULL REFERENCES releases(id) ON DELETE CASCADE,
    aoty_genre_id INTEGER NOT NULL REFERENCES genres(aoty_id),
    is_primary    INTEGER NOT NULL DEFAULT 1,
    PRIMARY KEY (release_id, aoty_genre_id)
);
CREATE TABLE IF NOT EXISTS genre_relations (
    parent_aoty_id INTEGER NOT NULL REFERENCES genres(aoty_id),
    child_aoty_id  INTEGER NOT NULL REFERENCES genres(aoty_id),
    PRIMARY KEY (parent_aoty_id, child_aoty_id)
);
CREATE TABLE IF NOT EXISTS monthly_genre_profile (
    year               INTEGER NOT NULL,
    month              INTEGER NOT NULL,
    listen_count       INTEGER NOT NULL DEFAULT 0,
    color_hex          TEXT    NOT NULL DEFAULT '#64748B',
    top_genre_color_hex TEXT   NOT NULL DEFAULT '#64748B',
    dominant_genre     TEXT,
    genres_json        TEXT,
    PRIMARY KEY (year, month)
);
CREATE TABLE IF NOT EXISTS listens (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp       INTEGER NOT NULL,
    year            INTEGER NOT NULL,
    month           INTEGER NOT NULL,
    track_id        TEXT REFERENCES tracks(id),
    raw_track_name  TEXT,
    raw_artist_name TEXT,
    raw_album_name  TEXT,
    raw_source_id   TEXT,
    source          TEXT NOT NULL DEFAULT 'lastfm'
);
CREATE INDEX IF NOT EXISTS idx_listens_track_id ON listens(track_id);
CREATE TABLE IF NOT EXISTS legacy_track_map (
    lastfm_id    TEXT PRIMARY KEY,
    track_id     TEXT REFERENCES tracks(id),
    match_method TEXT,
    confidence   REAL
);
CREATE TABLE IF NOT EXISTS release_variants (
    canonical_id TEXT NOT NULL REFERENCES releases(id) ON DELETE CASCADE,
    variant_id   TEXT NOT NULL REFERENCES releases(id) ON DELETE CASCADE,
    variant_type TEXT,
    sort_order   INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (canonical_id, variant_id)
);
CREATE TABLE IF NOT EXISTS release_sources (
    compilation_id TEXT NOT NULL REFERENCES releases(id) ON DELETE CASCADE,
    source_id      TEXT NOT NULL REFERENCES releases(id) ON DELETE CASCADE,
    disc_number    INTEGER,
    PRIMARY KEY (compilation_id, source_id)
);
CREATE TABLE IF NOT EXISTS artist_members (
    group_artist_id  TEXT NOT NULL REFERENCES artists(id) ON DELETE CASCADE,
    member_artist_id TEXT NOT NULL REFERENCES artists(id) ON DELETE CASCADE,
    sort_order       INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (group_artist_id, member_artist_id)
);
CREATE TABLE IF NOT EXISTS external_links (
    entity_type INTEGER NOT NULL,  -- 0=artist, 1=release
    entity_id   TEXT    NOT NULL,  -- ULID
    service     INTEGER NOT NULL,  -- 0=wikipedia 1=musicbrainz 2=spotify 3=apple_music 4=deezer 5=tidal 6=bandcamp 7=beatport
    link_value  TEXT    NOT NULL,  -- Wikipedia: page_id str; Bandcamp: full URL; others: platform ID/slug
    PRIMARY KEY (entity_type, entity_id, service)
);
CREATE TABLE IF NOT EXISTS release_soundtrack_meta (
    release_id        TEXT PRIMARY KEY REFERENCES releases(id) ON DELETE CASCADE,
    source_type       TEXT CHECK(source_type IN ('film','video_game','tv_series','musical','podcast','other')),
    industry_region   TEXT,  -- ISO 3166-1 alpha-2 (US, IN, GB, JP, ES, ...)
    original_language TEXT,  -- ISO 639-1 (en, hi, ta, es, ja, ...)
    platform           TEXT, -- video_game only: console/platform, e.g. 'n64', 'ps2', 'switch', 'pc'
    series              TEXT -- video_game only: franchise/series name, e.g. 'Ratchet & Clank'
);
CREATE TABLE IF NOT EXISTS collection_items (
    id                   INTEGER PRIMARY KEY AUTOINCREMENT,
    discogs_release_id   TEXT NOT NULL,
    discogs_instance_id  TEXT UNIQUE NOT NULL,
    release_id           TEXT REFERENCES releases(id),
    unresolved_reason    TEXT CHECK(unresolved_reason IN ('non_music','ambiguous','unresolved')),
    candidate_release_ids TEXT,
    catalog_number       TEXT,
    label                TEXT,
    date_added           TEXT,
    media_condition      TEXT,
    sleeve_condition     TEXT,
    notes                TEXT,
    discogs_folder       TEXT,
    discogs_genres       TEXT,
    coarse_genre         TEXT,
    hidden               INTEGER NOT NULL DEFAULT 0,
    created_at           INTEGER,
    updated_at           INTEGER,
    CHECK ((release_id IS NOT NULL AND unresolved_reason IS NULL)
        OR (release_id IS NULL AND unresolved_reason IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS ci_release_id ON collection_items(release_id);
CREATE INDEX IF NOT EXISTS ci_discogs_release_id ON collection_items(discogs_release_id);
CREATE INDEX IF NOT EXISTS ci_coarse_genre ON collection_items(coarse_genre);
CREATE TABLE IF NOT EXISTS collection_item_media (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    collection_item_id INTEGER NOT NULL REFERENCES collection_items(id) ON DELETE CASCADE,
    medium             TEXT NOT NULL CHECK(medium IN ('vinyl','cd','cassette','other')),
    format_coarse      TEXT CHECK(format_coarse IN ('album','ep','single','soundtrack')),
    disc_count         INTEGER,
    descriptors        TEXT,
    weight_g           INTEGER,
    color_primary      TEXT,
    color_effect       TEXT,
    packaging          TEXT CHECK(packaging IN ('gatefold','standard')),
    pressing_plant     TEXT,
    raw_text           TEXT,
    image_url          TEXT
);
CREATE INDEX IF NOT EXISTS cim_item_id ON collection_item_media(collection_item_id);
CREATE INDEX IF NOT EXISTS cim_medium ON collection_item_media(medium);
CREATE TABLE IF NOT EXISTS collection_item_releases (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    collection_item_id INTEGER NOT NULL REFERENCES collection_items(id) ON DELETE CASCADE,
    release_id         TEXT NOT NULL REFERENCES releases(id),
    UNIQUE(collection_item_id, release_id)
);
CREATE INDEX IF NOT EXISTS cir_item_id ON collection_item_releases(collection_item_id);
CREATE INDEX IF NOT EXISTS cir_release_id ON collection_item_releases(release_id);
CREATE TABLE IF NOT EXISTS collection_item_identifiers (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    collection_item_id INTEGER NOT NULL REFERENCES collection_items(id) ON DELETE CASCADE,
    id_type            TEXT NOT NULL,
    value              TEXT NOT NULL,
    description        TEXT
);
CREATE INDEX IF NOT EXISTS cii_item_id ON collection_item_identifiers(collection_item_id);
CREATE TABLE IF NOT EXISTS release_service_links (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    release_id    TEXT NOT NULL REFERENCES releases(id) ON DELETE CASCADE,
    service       INTEGER NOT NULL,
    service_id    TEXT NOT NULL,
    variant_label TEXT,
    release_date  TEXT,
    created_at    INTEGER,
    UNIQUE(release_id, service, service_id)
);
CREATE INDEX IF NOT EXISTS idx_rsl_release ON release_service_links(release_id);
CREATE TABLE IF NOT EXISTS stats_cache (
    key        TEXT PRIMARY KEY,   -- e.g. 'gender', 'era', 'nerd_days'
    value_json TEXT NOT NULL,      -- precomputed result, shape defined per key
    updated_at INTEGER
);
CREATE TABLE IF NOT EXISTS artist_year_medals (
    artist_id  TEXT NOT NULL REFERENCES artists(id) ON DELETE CASCADE,
    year       INTEGER NOT NULL,
    rank       INTEGER NOT NULL,   -- 1 = most-played artist that year, etc.
    plays      INTEGER NOT NULL,
    PRIMARY KEY (artist_id, year)
);
CREATE INDEX IF NOT EXISTS idx_artist_year_medals_artist ON artist_year_medals(artist_id);
CREATE TABLE IF NOT EXISTS canonical_lists (
    id           TEXT PRIMARY KEY,   -- slug, e.g. 'rs500-2020'
    name         TEXT NOT NULL,      -- "Rolling Stone's 500 Greatest Albums of All Time (2020)"
    short_name   TEXT,               -- "RS 500" — compact label for tight UI
    source_url   TEXT,
    total_count  INTEGER NOT NULL,
    publication  TEXT,               -- groups lists on the Lists page, e.g. 'rollingstone', 'pitchfork', 'other'
    list_type    TEXT NOT NULL DEFAULT 'all-time' CHECK (list_type IN ('all-time','annual')),  -- 'annual' = year-end lists (hidden from the Stats section)
    created_at   INTEGER,
    updated_at   INTEGER
);
CREATE TABLE IF NOT EXISTS canonical_list_entries (
    list_id        TEXT NOT NULL REFERENCES canonical_lists(id) ON DELETE CASCADE,
    rank           INTEGER NOT NULL,   -- internal sort key; always dense/unique per list, not necessarily user-facing
    release_id     TEXT REFERENCES releases(id),  -- NULL until matched/imported
    artist_name    TEXT NOT NULL,   -- raw list data — kept even once matched, for display/rematching
    album_title    TEXT NOT NULL,
    year           INTEGER,
    position_label TEXT,   -- optional display string ("2025 #1") for lists with no single global ranking
    PRIMARY KEY (list_id, rank)
);
CREATE INDEX IF NOT EXISTS idx_cle_release ON canonical_list_entries(release_id);
CREATE TABLE IF NOT EXISTS apple_match_status (
    release_id   TEXT PRIMARY KEY REFERENCES releases(id) ON DELETE CASCADE,
    status       TEXT NOT NULL,   -- 'verified' | 'needs_review' | 'unmatched' | 'no_match_available'
    checked_at   INTEGER
);
"""


def open_db(path=None) -> sqlite3.Connection:
    conn = sqlite3.connect(path or DB_PATH)
    conn.row_factory = sqlite3.Row
    conn.execute('PRAGMA foreign_keys = ON')
    conn.execute('PRAGMA journal_mode = WAL')
    conn.execute('PRAGMA synchronous = NORMAL')
    conn.execute('PRAGMA busy_timeout = 10000')
    return conn


def _bootstrap_tables(conn: sqlite3.Connection) -> None:
    """Create the base tables on a brand-new database.

    init_schema runs its additive ALTER migrations *before* executescript(SCHEMA)
    so that indexes in SCHEMA which reference migrated columns find them
    present. That ordering assumes the tables already exist — on a genuinely
    empty file every statement before executescript fails, so `init_schema`
    could not create a database from scratch at all.

    This pass runs SCHEMA statement-by-statement first, ignoring failures (an
    index over a not-yet-migrated column is expected to fail here and is
    created for real by the executescript at the end of init_schema). Every
    statement in SCHEMA is IF NOT EXISTS, so this is idempotent and a no-op on
    an existing database.
    """
    if conn.execute("SELECT COUNT(*) FROM sqlite_master WHERE type='table'").fetchone()[0]:
        # not a fresh database; normal migration path applies
        return

    for stmt in SCHEMA.split(';'):
        if not stmt.strip():
            continue
        try:
            conn.execute(stmt)
        except sqlite3.OperationalError:
            # index over a column added by a later ALTER; retried at the end
            pass
    conn.commit()


def init_schema(conn: sqlite3.Connection) -> None:
    _bootstrap_tables(conn)

    # Additive column migrations run before executescript so that any
    # indexes in SCHEMA that reference new columns find them already present.
    for ddl in [
        "ALTER TABLE releases ADD COLUMN release_group_mbid TEXT",
        "ALTER TABLE releases ADD COLUMN date_source TEXT",
        "ALTER TABLE releases ADD COLUMN aoty_score_critic INTEGER",
        "ALTER TABLE releases ADD COLUMN aoty_score_user REAL",
        "ALTER TABLE releases ADD COLUMN aoty_ratings_critic INTEGER",
        "ALTER TABLE releases ADD COLUMN aoty_ratings_user INTEGER",
        "ALTER TABLE tracks ADD COLUMN tempo_bpm REAL",
        "ALTER TABLE tracks ADD COLUMN audio_features TEXT",
        "ALTER TABLE artists ADD COLUMN mbid TEXT",
        "ALTER TABLE artists ADD COLUMN aoty_id INTEGER",
        "ALTER TABLE artists ADD COLUMN aoty_url TEXT",
        "ALTER TABLE artists ADD COLUMN slug TEXT",
        "ALTER TABLE artists ADD COLUMN type TEXT",
        "ALTER TABLE artists ADD COLUMN gender TEXT",
        "ALTER TABLE artists ADD COLUMN disambiguation TEXT",
        "ALTER TABLE artists ADD COLUMN is_supergroup INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE artists ADD COLUMN mb_attempted INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE artists ADD COLUMN cert TEXT",
        "ALTER TABLE release_aliases ADD COLUMN is_definitive INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE artist_aliases ADD COLUMN alias_type TEXT NOT NULL DEFAULT 'common'",
        "ALTER TABLE artist_aliases ADD COLUMN language TEXT",
        "ALTER TABLE artist_aliases ADD COLUMN sort_order INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE tracks ADD COLUMN canonical_track_id TEXT REFERENCES tracks(id)",
        "ALTER TABLE tracks ADD COLUMN track_variant_type TEXT",
        "ALTER TABLE artists ADD COLUMN spotify_popularity INTEGER",
        "ALTER TABLE artists ADD COLUMN spotify_followers INTEGER",
        "ALTER TABLE releases ADD COLUMN spotify_popularity INTEGER",
        "ALTER TABLE tracks ADD COLUMN spotify_popularity INTEGER",
        "ALTER TABLE tracks ADD COLUMN mix_name TEXT",
        "ALTER TABLE tracks ADD COLUMN musical_key TEXT",
        "ALTER TABLE tracks ADD COLUMN beatport_genre TEXT",
        "ALTER TABLE tracks ADD COLUMN beatport_sub_genre TEXT",
        # Listens columns added by sync.py in earlier versions — centralised here
        "ALTER TABLE listens ADD COLUMN ms_played INTEGER",
        "ALTER TABLE listens ADD COLUMN skipped INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE releases ADD COLUMN upc TEXT",
        "ALTER TABLE listens ADD COLUMN hidden INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE artist_aliases ADD COLUMN alias_norm TEXT",
        "ALTER TABLE release_aliases ADD COLUMN alias_norm TEXT",
        "ALTER TABLE release_aliases ADD COLUMN language TEXT",
        "ALTER TABLE tracks ADD COLUMN language TEXT",
        "ALTER TABLE releases ADD COLUMN album_art_thumb_url TEXT",
        "ALTER TABLE artists ADD COLUMN image_thumb_url TEXT",
        "ALTER TABLE tracks ADD COLUMN variant_section TEXT",
        "ALTER TABLE releases ADD COLUMN language TEXT",
        "ALTER TABLE releases ADD COLUMN country TEXT",
        # Don't re-add an ADD+RENAME pair for avg_listen_ts -> stat_avg_listen_ts:
        # the RENAME fails once the target exists, so the ADD just recreates a
        # blank column on every run.
        "ALTER TABLE artists ADD COLUMN stat_avg_listen_ts INTEGER",
        "ALTER TABLE artists ADD COLUMN stat_unique_tracks INTEGER",
        "ALTER TABLE artists ADD COLUMN stat_total_plays INTEGER",
        "ALTER TABLE artists ADD COLUMN stat_total_releases INTEGER",
        "ALTER TABLE artists ADD COLUMN stat_first_listen_ts INTEGER",
        "ALTER TABLE artists ADD COLUMN stat_last_listen_ts INTEGER",
        "ALTER TABLE artists ADD COLUMN stat_drift_days REAL",
        "ALTER TABLE releases ADD COLUMN stat_tracks_heard INTEGER",
        "ALTER TABLE releases ADD COLUMN stat_total_plays INTEGER",
        "ALTER TABLE releases ADD COLUMN stat_album_total_ms INTEGER",
        "ALTER TABLE releases ADD COLUMN stat_first_listen_ts INTEGER",
        "ALTER TABLE releases ADD COLUMN stat_last_listen_ts INTEGER",
        "ALTER TABLE releases ADD COLUMN stat_drift_days REAL",
        "ALTER TABLE tracks ADD COLUMN stat_total_plays INTEGER",
        "ALTER TABLE tracks ADD COLUMN stat_first_listen_ts INTEGER",
        "ALTER TABLE tracks ADD COLUMN stat_last_listen_ts INTEGER",
        "ALTER TABLE tracks ADD COLUMN stat_drift_days REAL",
        "ALTER TABLE releases ADD COLUMN credited_as TEXT",
        "ALTER TABLE canonical_list_entries ADD COLUMN position_label TEXT",
        "ALTER TABLE releases ADD COLUMN album_art_width INTEGER",
        "ALTER TABLE releases ADD COLUMN album_art_height INTEGER",
        "ALTER TABLE releases ADD COLUMN album_art_thumb_width INTEGER",
        "ALTER TABLE releases ADD COLUMN album_art_thumb_height INTEGER",
        "ALTER TABLE release_soundtrack_meta ADD COLUMN platform TEXT",
        "ALTER TABLE release_soundtrack_meta ADD COLUMN series TEXT",
        "ALTER TABLE collection_items ADD COLUMN hidden INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE collection_item_media ADD COLUMN image_url TEXT",
        "ALTER TABLE canonical_lists ADD COLUMN publication TEXT",
        "ALTER TABLE canonical_lists ADD COLUMN list_type TEXT NOT NULL DEFAULT 'all-time' CHECK (list_type IN ('all-time','annual'))",
        # is_supergroup was superseded by the more general secondary_type
        # column (which also covers 'virtual'/'standup') and no view ever
        # read it — make_prod_db.py was already stripping it from every
        # published DB, so this just removes the dead column at the source.
        "ALTER TABLE artists DROP COLUMN is_supergroup",
    ]:
        try:
            conn.execute(ddl)
        except sqlite3.OperationalError as e:
            # Three outcomes are expected and benign:
            #   "duplicate column name" — existing DB already migrated (ADD)
            #   "no such column"        — existing DB already migrated (DROP)
            #   "no such table"         — fresh DB; the column is in SCHEMA,
            #                             which executescript creates below
            # Everything else (locked, disk full, syntax error) must surface.
            # A blanket `except Exception: pass` here hides broken migrations.
            msg = str(e).lower()
            if 'duplicate column name' not in msg and 'no such table' not in msg:
                raise

    # Replace old track_aliases (track_id, alias, source) with the correct schema.
    # Safe because the table held no permanent data before this migration.
    old_cols = {r[1] for r in conn.execute('PRAGMA table_info(track_aliases)').fetchall()}
    if old_cols and 'alias_norm' not in old_cols:
        conn.execute('DROP TABLE IF EXISTS track_aliases')
        conn.execute('''
            CREATE TABLE IF NOT EXISTS track_aliases (
                track_id   TEXT NOT NULL REFERENCES tracks(id) ON DELETE CASCADE,
                alias      TEXT NOT NULL,
                alias_norm TEXT NOT NULL,
                alias_type TEXT NOT NULL DEFAULT 'common',
                language   TEXT,
                PRIMARY KEY (track_id, alias_norm)
            )
        ''')

    conn.execute('''
        CREATE TABLE IF NOT EXISTS settings (
            key   TEXT PRIMARY KEY,
            value TEXT
        )
    ''')

    # Create genre_relations if it doesn't exist yet
    conn.execute('''
        CREATE TABLE IF NOT EXISTS genre_relations (
            parent_aoty_id INTEGER NOT NULL REFERENCES genres(aoty_id),
            child_aoty_id  INTEGER NOT NULL REFERENCES genres(aoty_id),
            PRIMARY KEY (parent_aoty_id, child_aoty_id)
        )
    ''')
    conn.execute('''
        CREATE UNIQUE INDEX IF NOT EXISTS listens_ts_src
        ON listens(timestamp, raw_source_id)
    ''')
    conn.execute('''
        CREATE TABLE IF NOT EXISTS monthly_genre_profile (
            year               INTEGER NOT NULL,
            month              INTEGER NOT NULL,
            listen_count       INTEGER NOT NULL DEFAULT 0,
            color_hex          TEXT    NOT NULL DEFAULT '#64748B',
            top_genre_color_hex TEXT   NOT NULL DEFAULT '#64748B',
            dominant_genre     TEXT,
            genres_json        TEXT,
            PRIMARY KEY (year, month)
        )
    ''')
    conn.commit()

    # Migrate genres to use aoty_id as primary key (drop old auto-increment id)
    rg_cols = {row[1] for row in conn.execute('PRAGMA table_info(release_genres)').fetchall()}
    if 'genre_id' in rg_cols and 'aoty_genre_id' not in rg_cols:
        conn.executescript("""
            PRAGMA foreign_keys = OFF;
            CREATE TABLE genres_new (
                aoty_id INTEGER PRIMARY KEY,
                name    TEXT NOT NULL UNIQUE,
                slug    TEXT NOT NULL UNIQUE
            );
            INSERT OR IGNORE INTO genres_new (aoty_id, name, slug)
                SELECT aoty_id, name, slug FROM genres WHERE aoty_id IS NOT NULL;
            CREATE TABLE release_genres_new (
                release_id    TEXT    NOT NULL REFERENCES releases(id) ON DELETE CASCADE,
                aoty_genre_id INTEGER NOT NULL REFERENCES genres_new(aoty_id),
                is_primary    INTEGER NOT NULL DEFAULT 1,
                PRIMARY KEY (release_id, aoty_genre_id)
            );
            INSERT OR IGNORE INTO release_genres_new (release_id, aoty_genre_id, is_primary)
                SELECT rg.release_id, g.aoty_id, rg.is_primary
                FROM release_genres rg
                JOIN genres g ON rg.genre_id = g.id
                WHERE g.aoty_id IS NOT NULL;
            DROP TABLE release_genres;
            DROP TABLE genres;
            ALTER TABLE genres_new RENAME TO genres;
            ALTER TABLE release_genres_new RENAME TO release_genres;
            PRAGMA foreign_keys = ON;
        """)
        conn.commit()

    # Migrate collection_items to the discogs_instance_id-keyed schema — old
    # rows were CSV-derived with one medium per item and no per-instance
    # identity; re-synced fresh from the Discogs API rather than migrated in
    # place, since the old rows can't populate instance_id or per-medium detail.
    ci_cols = {r[1] for r in conn.execute('PRAGMA table_info(collection_items)').fetchall()}
    if ci_cols and 'discogs_instance_id' not in ci_cols:
        conn.executescript("""
            PRAGMA foreign_keys = OFF;
            DROP TABLE IF EXISTS collection_item_media;
            DROP TABLE IF EXISTS collection_item_identifiers;
            DROP TABLE collection_items;
            PRAGMA foreign_keys = ON;
        """)
        conn.commit()
        ci_cols = set()

    # Relax release_id to nullable and add unresolved_reason/candidate_release_ids
    # so a Discogs item that doesn't resolve to a release still gets a row (with
    # a documented reason) — otherwise its discogs_instance_id never enters the
    # "already seen" set and a sync reprocesses it, and every other perpetually
    # unresolved item, forever. Existing rows are all linked, so they carry the
    # migration's CHECK constraint (release_id set, reason NULL) automatically.
    if ci_cols and 'unresolved_reason' not in ci_cols:
        conn.executescript("""
            PRAGMA foreign_keys = OFF;
            CREATE TABLE collection_items_new (
                id                    INTEGER PRIMARY KEY AUTOINCREMENT,
                discogs_release_id    TEXT NOT NULL,
                discogs_instance_id   TEXT UNIQUE NOT NULL,
                release_id            TEXT REFERENCES releases(id),
                unresolved_reason     TEXT CHECK(unresolved_reason IN ('non_music','ambiguous','unresolved')),
                candidate_release_ids TEXT,
                catalog_number        TEXT,
                label                 TEXT,
                date_added            TEXT,
                media_condition       TEXT,
                sleeve_condition      TEXT,
                notes                 TEXT,
                discogs_folder        TEXT,
                discogs_genres        TEXT,
                coarse_genre          TEXT,
                hidden                INTEGER NOT NULL DEFAULT 0,
                created_at            INTEGER,
                updated_at            INTEGER,
                CHECK ((release_id IS NOT NULL AND unresolved_reason IS NULL)
                    OR (release_id IS NULL AND unresolved_reason IS NOT NULL))
            );
            INSERT INTO collection_items_new
                (id, discogs_release_id, discogs_instance_id, release_id,
                 catalog_number, label, date_added, media_condition, sleeve_condition,
                 notes, discogs_folder, discogs_genres, coarse_genre, hidden,
                 created_at, updated_at)
            SELECT id, discogs_release_id, discogs_instance_id, release_id,
                   catalog_number, label, date_added, media_condition, sleeve_condition,
                   notes, discogs_folder, discogs_genres, coarse_genre, hidden,
                   created_at, updated_at
            FROM collection_items;
            DROP TABLE collection_items;
            ALTER TABLE collection_items_new RENAME TO collection_items;
            PRAGMA foreign_keys = ON;
        """)
        conn.commit()

    # Migrate release_variants: drop CHECK constraint on variant_type so it can
    # store comma-separated multi-type values like 'anniversary,remix'.
    rv_row = conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name='release_variants'"
    ).fetchone()
    if rv_row and 'CHECK' in rv_row[0]:
        conn.executescript("""
            PRAGMA foreign_keys = OFF;
            CREATE TABLE release_variants_new (
                canonical_id TEXT NOT NULL REFERENCES releases(id) ON DELETE CASCADE,
                variant_id   TEXT NOT NULL REFERENCES releases(id) ON DELETE CASCADE,
                variant_type TEXT,
                sort_order   INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (canonical_id, variant_id)
            );
            INSERT INTO release_variants_new SELECT * FROM release_variants;
            DROP TABLE release_variants;
            ALTER TABLE release_variants_new RENAME TO release_variants;
            PRAGMA foreign_keys = ON;
        """)
        conn.commit()

    conn.executescript(SCHEMA)
    conn.commit()

    # Post-SCHEMA: indexes and backfills that depend on columns added above
    conn.execute('CREATE INDEX IF NOT EXISTS artist_aliases_norm ON artist_aliases (alias_norm)')
    conn.execute('CREATE INDEX IF NOT EXISTS release_aliases_norm ON release_aliases (alias_norm)')
    conn.execute('CREATE INDEX IF NOT EXISTS track_aliases_norm ON track_aliases (alias_norm)')
    conn.execute('UPDATE artist_aliases SET alias_norm = lower(alias) WHERE alias_norm IS NULL')
    conn.execute('UPDATE release_aliases SET alias_norm = lower(alias) WHERE alias_norm IS NULL')
    conn.commit()


def upsert_external_link(conn: sqlite3.Connection,
                         entity_type: int, entity_id: str,
                         service: int, link_value: str) -> None:
    """Insert or update a single external link row."""
    conn.execute(
        'INSERT INTO external_links (entity_type, entity_id, service, link_value)'
        ' VALUES (?, ?, ?, ?)'
        ' ON CONFLICT(entity_type, entity_id, service)'
        ' DO UPDATE SET link_value = excluded.link_value',
        (entity_type, entity_id, service, link_value),
    )


def link_discogs(conn: sqlite3.Connection, release_id: str,
                 discogs_id: int | str) -> None:
    """Associate a DB release with its Discogs release ID.

    Stores the integer Discogs release ID in external_links (service=EL_SVC_DISCOGS).
    Safe to call multiple times — idempotent.
    """
    upsert_external_link(conn, EL_RELEASE, release_id, EL_SVC_DISCOGS, str(discogs_id))


def get_release_by_discogs_id(conn: sqlite3.Connection,
                               discogs_id: int | str) -> 'sqlite3.Row | None':
    """Look up a DB release by its Discogs ID. Returns None if not linked."""
    return conn.execute(
        'SELECT r.* FROM releases r'
        ' JOIN external_links el ON el.entity_id = r.id'
        ' WHERE el.entity_type = ? AND el.service = ? AND el.link_value = ?',
        (EL_RELEASE, EL_SVC_DISCOGS, str(discogs_id)),
    ).fetchone()


def merge_variant_tracks(conn: sqlite3.Connection, canonical_id: str, variant_id: str) -> 'tuple[int, int]':
    """Move listens from shared variant tracks to canonical tracks (ISRC, then title
    fallback), then hide those shared tracks on the variant.

    Returns (listens_moved, tracks_hidden).
    """
    canon_rows = conn.execute(
        'SELECT id, isrc, title FROM tracks WHERE release_id=? AND hidden=0', [canonical_id]
    ).fetchall()
    by_isrc  = {r[1]: r[0] for r in canon_rows if r[1]}
    by_title = {ascii_key(r[2]): r[0] for r in canon_rows}

    var_rows = conn.execute(
        'SELECT id, isrc, title FROM tracks WHERE release_id=? AND hidden=0', [variant_id]
    ).fetchall()

    listens_moved = tracks_hidden = 0
    for vid, visrc, vtitle in var_rows:
        canon_tid = (by_isrc.get(visrc) if visrc else None) or by_title.get(ascii_key(vtitle))
        if not canon_tid:
            continue
        listens_moved += conn.execute(
            'UPDATE listens SET track_id=? WHERE track_id=?', [canon_tid, vid]
        ).rowcount
        conn.execute('UPDATE tracks SET hidden=1 WHERE id=?', [vid])
        tracks_hidden += 1
    return listens_moved, tracks_hidden


def upsert_service_link(conn: sqlite3.Connection, release_id: str, service: int,
                        service_id: str, variant_label: 'str | None' = None,
                        release_date: 'str | None' = None) -> None:
    """Insert or update a streaming/service ID for a release in release_service_links.

    variant_label=None means this is the canonical pressing link.
    variant_label='Deluxe Edition' groups this as a named variant.
    Safe to call multiple times — idempotent.
    """
    now = int(time.time())
    conn.execute(
        '''INSERT INTO release_service_links
           (release_id, service, service_id, variant_label, release_date, created_at)
           VALUES (?,?,?,?,?,?)
           ON CONFLICT(release_id, service, service_id)
           DO UPDATE SET variant_label = excluded.variant_label,
                         release_date  = excluded.release_date''',
        [release_id, service, service_id, variant_label, release_date, now],
    )


def upsert_artist_alias(conn: sqlite3.Connection, artist_id: str, alias: str,
                        alias_type: str = 'common', language: str = None,
                        source: str = 'manual', sort_order: int = 0) -> None:
    conn.execute(
        'INSERT INTO artist_aliases (artist_id, alias, alias_norm, alias_type, language, source, sort_order)'
        ' VALUES (?, ?, ?, ?, ?, ?, ?)'
        ' ON CONFLICT(artist_id, alias) DO UPDATE SET'
        '   alias_norm = excluded.alias_norm,'
        '   alias_type = excluded.alias_type,'
        '   language   = COALESCE(excluded.language, language),'
        '   sort_order = excluded.sort_order',
        (artist_id, alias, normalize_text(alias), alias_type, language, source, sort_order),
    )


def upsert_release_alias(conn: sqlite3.Connection, release_id: str, alias: str,
                         is_definitive: int = 0, language: str = None,
                         source: str = 'manual', alias_type: str = 'dsp') -> None:
    conn.execute(
        'INSERT INTO release_aliases (release_id, alias, alias_norm, is_definitive, language, source, alias_type)'
        ' VALUES (?, ?, ?, ?, ?, ?, ?)'
        ' ON CONFLICT(release_id, alias) DO UPDATE SET'
        '   alias_norm    = excluded.alias_norm,'
        '   is_definitive = excluded.is_definitive,'
        '   language      = COALESCE(excluded.language, language),'
        '   alias_type    = excluded.alias_type',
        (release_id, alias, normalize_text(alias), is_definitive, language, source, alias_type),
    )


def upsert_track_alias(conn: sqlite3.Connection, track_id: str, alias: str,
                       alias_type: str = 'common', language: str = None) -> None:
    conn.execute(
        'INSERT INTO track_aliases (track_id, alias, alias_norm, alias_type, language)'
        ' VALUES (?, ?, ?, ?, ?)'
        ' ON CONFLICT(track_id, alias_norm) DO UPDATE SET'
        '   alias      = excluded.alias,'
        '   alias_type = excluded.alias_type,'
        '   language   = COALESCE(excluded.language, language)',
        (track_id, alias, normalize_text(alias), alias_type, language),
    )


def add_track_alias(conn: sqlite3.Connection, track_id: str, alias: str,
                    alias_type: str = 'common', language: str | None = None) -> None:
    """Insert a track alias, ignoring if (track_id, alias_norm) already exists.

    Simple insert-or-ignore counterpart to `upsert_track_alias` — use this
    when you just want the alias recorded once and don't need to overwrite
    an existing row's alias_type/language.
    """
    conn.execute(
        'INSERT OR IGNORE INTO track_aliases (track_id, alias, alias_norm, alias_type, language)'
        ' VALUES (?,?,?,?,?)',
        [track_id, alias, normalize_text(alias), alias_type, language],
    )


def add_release_alias(conn: sqlite3.Connection, release_id: str, alias: str) -> None:
    """Insert a release alias, ignoring if (release_id, alias) already exists.

    Simple insert-or-ignore counterpart to `upsert_release_alias` — leaves
    is_definitive/source/alias_type at their table defaults.
    """
    conn.execute(
        'INSERT OR IGNORE INTO release_aliases (release_id, alias, alias_norm)'
        ' VALUES (?,?,?)',
        [release_id, alias, normalize_text(alias)],
    )


# ── Concerts (setlist.fm) ───────────────────────────────────────────────────────

def get_or_create_artist_by_name(conn: sqlite3.Connection, name: str,
                                  mbid: 'str | None' = None) -> str:
    """Resolve an artist by MBID (if given) then name/alias, creating a hidden-free
    stub row (no releases) if none matches. Used for concert-attendance imports,
    where the performer may not otherwise exist in the catalog."""
    row = None
    if mbid:
        row = conn.execute('SELECT id FROM artists WHERE mbid = ?', [mbid]).fetchone()
    row = row or (
        conn.execute('SELECT id FROM artists WHERE lower(name) = lower(?)', [name]).fetchone()
        or conn.execute(
            '''SELECT a.id FROM artists a JOIN artist_aliases al ON al.artist_id = a.id
               WHERE lower(al.alias) = lower(?)''', [name],
        ).fetchone()
    )
    if row:
        return row[0]

    artist_id = new_ulid()
    existing_slugs = {r[0] for r in conn.execute('SELECT slug FROM artists WHERE slug IS NOT NULL')}
    slug = unique_slug(latin_slug_base(name), existing_slugs)
    conn.execute(
        '''INSERT INTO artists (id, name, slug, mbid, hidden, created_at, updated_at)
           VALUES (?, ?, ?, ?, 0, strftime('%s','now'), strftime('%s','now'))''',
        [artist_id, name, slug, mbid],
    )
    return artist_id


def upsert_venue(conn: sqlite3.Connection, name: str, city: 'str | None',
                  state: 'str | None', country: 'str | None', setlistfm_id: str) -> str:
    """Resolve a venue by its setlist.fm ID, creating it if missing."""
    row = conn.execute('SELECT id FROM venues WHERE setlistfm_id = ?', [setlistfm_id]).fetchone()
    if row:
        return row[0]

    venue_id = new_ulid()
    conn.execute(
        '''INSERT INTO venues (id, name, city, state, country, setlistfm_id, created_at, updated_at)
           VALUES (?, ?, ?, ?, ?, ?, strftime('%s','now'), strftime('%s','now'))''',
        [venue_id, name, city, state, country, setlistfm_id],
    )
    return venue_id


def upsert_concert_event(conn: sqlite3.Connection, venue_id: str, event_date: str) -> str:
    """Resolve a concert_events row by (venue, date), creating it if missing.

    is_festival/festival_name are left at their defaults (0/NULL) — setlist.fm
    doesn't expose festival grouping, so that's set manually after import.
    """
    row = conn.execute(
        'SELECT id FROM concert_events WHERE venue_id = ? AND event_date = ?', [venue_id, event_date]
    ).fetchone()
    if row:
        return row[0]

    event_id = new_ulid()
    conn.execute(
        '''INSERT INTO concert_events (id, event_date, venue_id, is_festival, festival_name, created_at, updated_at)
           VALUES (?, ?, ?, 0, NULL, strftime('%s','now'), strftime('%s','now'))''',
        [event_id, event_date, venue_id],
    )
    return event_id


def upsert_concert_performance(conn: sqlite3.Connection, url: str, record: dict) -> str:
    """Upsert one concert_performances row (+ its venue/event) from a parsed
    setlist.fm record (see mdb_apis.parse_setlistfm_setlist). Idempotent on
    setlistfm_url.

    billing/set_order are left NULL — setlist.fm exposes no billing-order data,
    and guessing "only performance so far at this event = headliner" is unsafe:
    importing a second act's URL for the same event later would leave the
    first row's guess stranded and possibly wrong (e.g. a support act imported
    before its headliner). Set these manually after import instead.
    """
    existing = conn.execute(
        'SELECT id FROM concert_performances WHERE setlistfm_url = ?', [url]
    ).fetchone()
    if existing:
        return existing[0]

    artist_id = get_or_create_artist_by_name(conn, record['artist_name'], record.get('artist_mbid'))
    venue_id = upsert_venue(conn, record['venue_name'], record.get('city'), record.get('state'),
                            record.get('country'), record['venue_setlistfm_id'])
    event_id = upsert_concert_event(conn, venue_id, record['event_date'])

    performance_id = new_ulid()
    conn.execute(
        '''INSERT INTO concert_performances
           (id, event_id, artist_id, tour_name, showtime, setlistfm_url, notes, created_at, updated_at)
           VALUES (?, ?, ?, ?, NULL, ?, NULL, strftime('%s','now'), strftime('%s','now'))''',
        [performance_id, event_id, artist_id, record.get('tour_name'), url],
    )
    return performance_id


# ── Import helpers ─────────────────────────────────────────────────────────────

def _best_image(images: list) -> 'str | None':
    if not images:
        return None
    return sorted(images, key=lambda i: (i.get('height') or 0) * (i.get('width') or 0),
                  reverse=True)[0]['url']


def _sp_type(album: dict) -> str:
    return {'album': 'album', 'single': 'single', 'compilation': 'compilation'}.get(
        album.get('album_type', '').lower(), 'album')


_VARIOUS_ARTISTS_SPOTIFY_ID = '0LyfQWJT6nXafLPZqxe9Of'


def _is_various_artists(sp_artist: dict) -> bool:
    return (sp_artist.get('id') == _VARIOUS_ARTISTS_SPOTIFY_ID
            or sp_artist.get('name', '').lower() == 'various artists')


def upsert_artist(cur, sp_artist: dict) -> 'tuple[str, bool]':
    """Insert or update an artist from Spotify data. Returns (artist_id, created)."""
    sid = sp_artist['id']
    row = cur.execute('SELECT id FROM artists WHERE spotify_id = ?', (sid,)).fetchone()
    now = int(time.time())
    if row:
        cur.execute(
            'UPDATE artists SET name = ?, image_url = ?, image_source = ?,'
            ' spotify_popularity = ?, spotify_followers = ?, updated_at = ?'
            ' WHERE id = ?',
            (sp_artist['name'], _best_image(sp_artist.get('images', [])), 'spotify',
             sp_artist.get('popularity'), sp_artist.get('followers', {}).get('total'),
             now, row[0])
        )
        return row[0], False
    base     = latin_slug_base(sp_artist['name'])
    existing = {r[0] for r in cur.execute('SELECT slug FROM artists WHERE slug IS NOT NULL').fetchall()}
    slug     = unique_slug(base, existing)
    aid      = new_ulid()
    cur.execute(
        'INSERT INTO artists (id, slug, name, spotify_id, image_url, image_source,'
        ' spotify_popularity, spotify_followers, created_at, updated_at)'
        ' VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
        (aid, slug, sp_artist['name'], sid,
         _best_image(sp_artist.get('images', [])), 'spotify',
         sp_artist.get('popularity'), sp_artist.get('followers', {}).get('total'),
         now, now)
    )
    return aid, True


def upsert_release(cur, sp_album: dict, primary_artist_id: str) -> 'tuple[str, bool]':
    """Insert or update a release from Spotify album data. Returns (release_id, created)."""
    sid          = sp_album['id']
    row          = cur.execute(
        'SELECT id, release_date, date_source FROM releases WHERE spotify_id = ?', (sid,)
    ).fetchone()
    now          = int(time.time())
    release_date = sp_album.get('release_date', '')
    precision    = sp_album.get('release_date_precision', 'year')
    if precision == 'month':
        release_date = release_date[:7]
    elif precision != 'day':
        release_date = release_date[:4]
    release_year   = int(release_date[:4]) if release_date else None
    art            = _best_image(sp_album.get('images', []))
    clean_title    = _base_title(sp_album['name'])
    type_secondary = 'soundtrack' if is_soundtrack_title(sp_album['name']) else None

    if row:
        update_date = _should_update_date(row['release_date'], row['date_source'],
                                          release_date, 'spotify')
        date_fields = ', release_date = ?, release_year = ?, date_source = ?' if update_date else ''
        date_vals   = (release_date, release_year, 'spotify') if update_date else ()
        cur.execute(
            f'UPDATE releases SET title = ?, primary_artist_id = ?, type = ?,'
            f' type_secondary = COALESCE(type_secondary, ?){date_fields},'
            f' label = ?, album_art_url = ?, album_art_thumb_url = COALESCE(album_art_thumb_url, ?),'
            f' album_art_source = ?, total_tracks = ?,'
            f' spotify_popularity = ?, updated_at = ? WHERE id = ?',
            (clean_title, primary_artist_id, _sp_type(sp_album),
             type_secondary, *date_vals,
             sp_album.get('label'), art, art, 'spotify',
             sp_album.get('total_tracks'), sp_album.get('popularity'), now, row['id'])
        )
        return row['id'], False

    slug       = release_slug(cur, clean_title, primary_artist_id)
    release_id = new_ulid()
    cur.execute(
        'INSERT INTO releases (id, slug, title, primary_artist_id, type, type_secondary,'
        ' release_date, release_year, label, spotify_id, album_art_url, album_art_thumb_url,'
        ' album_art_source, total_tracks, spotify_popularity, date_source, created_at, updated_at)'
        ' VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
        (release_id, slug, clean_title, primary_artist_id, _sp_type(sp_album),
         type_secondary, release_date, release_year, sp_album.get('label'), sid, art, art, 'spotify',
         sp_album.get('total_tracks'), sp_album.get('popularity'), 'spotify', now, now)
    )
    # Also record the canonical Spotify ID in release_service_links
    upsert_service_link(cur, release_id, EL_SVC_SPOTIFY, sid,
                        variant_label=None, release_date=release_date)
    return release_id, True


def upsert_tracks(cur, release_id: str, full_tracks: list,
                  artist_map: dict, mb_by_isrc: dict, mb_by_title: dict,
                  variant_section: 'str | None' = None) -> 'tuple[int, int]':
    """Upsert tracks from Spotify full-track objects enriched with MB MBID dicts.

    variant_section: if set, new tracks are inserted with this variant_section value
    (marks them as variant-exclusive, grouped under this label in the tracklist).
    Existing tracks already belonging to a different release are not moved, and their
    variant_section is only set if it is currently NULL.
    Returns (created_count, updated_count).
    """
    created = updated = 0
    now     = int(time.time())
    for sp in full_tracks:
        if sp is None:
            continue
        sid        = sp['id']
        isrc       = (sp.get('external_ids') or {}).get('isrc')
        track_mbid = mb_by_isrc.get(isrc) if isrc else None
        if not track_mbid:
            track_mbid = mb_by_title.get(ascii_key(sp.get('name', '')))
        row = cur.execute('SELECT id, title, release_id, variant_section FROM tracks WHERE spotify_id = ?', (sid,)).fetchone()
        if row:
            track_id, existing_title, existing_release_id, existing_vs = row[0], row[1], row[2], row[3]
            target_release_id = release_id if existing_release_id == release_id else existing_release_id
            title_to_store = resolve_title(sp['name'], existing_title)
            # Only set variant_section if the track doesn't already have one
            is_canonical_track = (existing_vs is None) and (target_release_id == release_id)
            new_vs = existing_vs if is_canonical_track else (
                variant_section if existing_vs is None else existing_vs
            )
            try:
                cur.execute(
                    'UPDATE tracks SET release_id = ?, title = ?, track_number = ?,'
                    ' disc_number = ?, duration_ms = ?, is_explicit = ?, isrc = ?,'
                    ' mbid = ?, spotify_popularity = ?, variant_section = ?, updated_at = ? WHERE id = ?',
                    (target_release_id, title_to_store, sp.get('track_number'), sp.get('disc_number', 1),
                     sp.get('duration_ms'), 1 if sp.get('explicit') else 0,
                     isrc, track_mbid, sp.get('popularity'), new_vs, now, track_id)
                )
            except sqlite3.IntegrityError:
                cur.execute(
                    'UPDATE tracks SET release_id = ?, title = ?, track_number = ?,'
                    ' disc_number = ?, duration_ms = ?, is_explicit = ?, isrc = ?,'
                    ' spotify_popularity = ?, variant_section = ?, updated_at = ? WHERE id = ?',
                    (target_release_id, title_to_store, sp.get('track_number'), sp.get('disc_number', 1),
                     sp.get('duration_ms'), 1 if sp.get('explicit') else 0,
                     isrc, sp.get('popularity'), new_vs, now, track_id)
                )
            updated += 1
        else:
            track_id       = new_ulid()
            title_to_store = resolve_title(sp['name'])
            try:
                cur.execute(
                    'INSERT INTO tracks (id, title, release_id, track_number, disc_number,'
                    ' duration_ms, is_explicit, spotify_id, mbid, isrc,'
                    ' spotify_popularity, variant_section, created_at, updated_at)'
                    ' VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
                    (track_id, title_to_store, release_id, sp.get('track_number'),
                     sp.get('disc_number', 1), sp.get('duration_ms'),
                     1 if sp.get('explicit') else 0, sid, track_mbid, isrc,
                     sp.get('popularity'), variant_section, now, now)
                )
            except sqlite3.IntegrityError:
                cur.execute(
                    'INSERT INTO tracks (id, title, release_id, track_number, disc_number,'
                    ' duration_ms, is_explicit, spotify_id, isrc,'
                    ' spotify_popularity, variant_section, created_at, updated_at)'
                    ' VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
                    (track_id, title_to_store, release_id, sp.get('track_number'),
                     sp.get('disc_number', 1), sp.get('duration_ms'),
                     1 if sp.get('explicit') else 0, sid, isrc,
                     sp.get('popularity'), variant_section, now, now)
                )
            created += 1
        cur.execute('DELETE FROM track_artists WHERE track_id = ?', (track_id,))
        for i, a in enumerate(sp.get('artists', [])):
            aid = artist_map.get(a['id'])
            if aid:
                try:
                    cur.execute(
                        'INSERT INTO track_artists (track_id, artist_id, role) VALUES (?, ?, ?)',
                        (track_id, aid, 'main' if i == 0 else 'featured')
                    )
                except sqlite3.IntegrityError:
                    pass
    return created, updated


# ── MusicBrainz upsert helpers ─────────────────────────────────────────────────

def upsert_artist_mb(cur, mb_artist: dict) -> 'tuple[str, bool]':
    """Insert or update an artist from a MusicBrainz artist-credit 'artist' sub-dict.
    Returns (artist_id, created)."""
    mbid = (mb_artist.get('id') or '').strip()
    name = (mb_artist.get('name') or '').strip()
    now  = int(time.time())

    # Match by MBID first (most reliable)
    if mbid:
        row = cur.execute('SELECT id FROM artists WHERE mbid = ?', (mbid,)).fetchone()
        if row:
            cur.execute('UPDATE artists SET name = ?, updated_at = ? WHERE id = ?',
                        (name, now, row[0]))
            return row[0], False

    # Match by name — artist may exist from a prior Spotify import with no MBID yet
    row = cur.execute(
        'SELECT id FROM artists WHERE lower(name) = lower(?)', (name,)
    ).fetchone()
    if row:
        if mbid:
            try:
                cur.execute('UPDATE artists SET mbid = ?, updated_at = ? WHERE id = ?',
                            (mbid, now, row[0]))
            except sqlite3.IntegrityError:
                # MBID already on a different row — leave it
                pass
        return row[0], False

    # New artist
    base     = latin_slug_base(name, mbid=mbid)
    existing = {r[0] for r in cur.execute(
        'SELECT slug FROM artists WHERE slug IS NOT NULL').fetchall()}
    slug = unique_slug(base, existing)
    aid  = new_ulid()
    cur.execute(
        'INSERT INTO artists (id, slug, name, mbid, created_at, updated_at)'
        ' VALUES (?, ?, ?, ?, ?, ?)',
        (aid, slug, name, mbid or None, now, now),
    )
    return aid, True


def upsert_release_mb(cur, mb_data: dict, primary_artist_id: 'str | None',
                      image_url: 'str | None' = None) -> 'tuple[str, bool]':
    """Insert or update a release from a MusicBrainz release data dict.
    Returns (release_id, created)."""
    mbid      = (mb_data.get('id') or '').strip()
    title     = (mb_data.get('title') or '').strip()
    date_raw  = (mb_data.get('date') or '').strip()
    rel_year  = int(date_raw[:4]) if date_raw and date_raw[:4].isdigit() else None
    rg        = mb_data.get('release-group') or {}
    rg_mbid   = rg.get('id')
    rg_type   = (rg.get('primary-type') or '').lower() or 'album'
    rg_secondary_types = [s.lower() for s in (rg.get('secondary-types') or [])]
    # Derive type_secondary from MB release group, then fall back to title detection
    _known_secondary = {'compilation', 'soundtrack', 'live', 'remix', 'dj-mix',
                        'mixtape', 'demo', 'spokenword', 'interview', 'audiobook',
                        'audio drama', 'field recording'}
    type_secondary = next((s for s in rg_secondary_types if s in _known_secondary), None)
    if type_secondary is None and is_soundtrack_title(title):
        type_secondary = 'soundtrack'
    now       = int(time.time())

    label = ''
    for info in (mb_data.get('label-info') or []):
        lbl = (info.get('label') or {}).get('name', '')
        if lbl:
            label = lbl
            break

    barcode = (mb_data.get('barcode') or '').strip()
    upc = normalize_upc(barcode) if barcode else None

    total_tracks = sum(
        len(m.get('tracks') or []) for m in (mb_data.get('media') or [])
    )

    row = cur.execute(
        'SELECT id, release_date, date_source, album_art_url FROM releases WHERE mbid = ?',
        (mbid,),
    ).fetchone()

    if row:
        update_date = _should_update_date(row['release_date'], row['date_source'],
                                          date_raw, 'musicbrainz')
        date_fields = ', release_date = ?, release_year = ?, date_source = ?' if update_date else ''
        date_vals   = (date_raw, rel_year, 'musicbrainz') if update_date else ()
        cur.execute(
            f'UPDATE releases SET title = ?, primary_artist_id = ?, type = ?,'
            f' type_secondary = COALESCE(type_secondary, ?){date_fields},'
            f' label = ?, release_group_mbid = ?, total_tracks = ?,'
            f' upc = COALESCE(upc, ?), updated_at = ?'
            f' WHERE id = ?',
            (title, primary_artist_id, rg_type, type_secondary, *date_vals,
             label or None, rg_mbid, total_tracks, upc, now, row['id']),
        )
        if image_url and not row['album_art_url']:
            cur.execute(
                'UPDATE releases SET album_art_url = ?, album_art_source = ? WHERE id = ?',
                (image_url, 'coverartarchive', row['id']),
            )
        return row['id'], False

    slug       = release_slug(cur, title, primary_artist_id, mbid=mbid)
    release_id = new_ulid()
    cur.execute(
        'INSERT INTO releases (id, slug, title, primary_artist_id, type, type_secondary,'
        ' release_date, release_year, label, mbid, release_group_mbid, album_art_url,'
        ' album_art_source, total_tracks, upc, date_source, created_at, updated_at)'
        ' VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
        (release_id, slug, title, primary_artist_id, rg_type, type_secondary,
         date_raw or None, rel_year, label or None,
         mbid or None, rg_mbid,
         image_url, 'coverartarchive' if image_url else None,
         total_tracks, upc, 'musicbrainz' if date_raw else None,
         now, now),
    )
    return release_id, True


def upsert_release_beatport(cur, beatport_id: int, title: str,
                            primary_artist_id: 'str | None',
                            date_raw: str, label: str,
                            image_url: 'str | None',
                            total_tracks: int,
                            album_type: str) -> 'tuple[str, bool]':
    """Insert or update a release from Beatport data.
    Identifies existing releases via the external_links table (EL_SVC_BEATPORT).
    Returns (release_id, created)."""
    now = int(time.time())

    row = cur.execute(
        'SELECT el.entity_id FROM external_links el'
        ' WHERE el.entity_type = ? AND el.service = ? AND el.link_value = ?',
        (EL_RELEASE, EL_SVC_BEATPORT, str(beatport_id)),
    ).fetchone()

    if row:
        release_id  = row[0]
        date_fields = ''
        date_vals: tuple = ()
        if date_raw:
            rel_year    = int(date_raw[:4]) if date_raw[:4].isdigit() else None
            date_fields = ', release_date = ?, release_year = ?, date_source = ?'
            date_vals   = (date_raw, rel_year, 'beatport')
        cur.execute(
            f'UPDATE releases SET title = ?, primary_artist_id = ?, type = ?{date_fields},'
            f' label = ?, total_tracks = ?, updated_at = ? WHERE id = ?',
            (title, primary_artist_id, album_type, *date_vals,
             label or None, total_tracks, now, release_id),
        )
        if image_url:
            cur.execute(
                'UPDATE releases SET album_art_url = COALESCE(album_art_url, ?),'
                ' album_art_source = COALESCE(album_art_source, ?) WHERE id = ?',
                (image_url, 'beatport', release_id),
            )
        return release_id, False

    rel_year   = int(date_raw[:4]) if date_raw and date_raw[:4].isdigit() else None
    slug       = release_slug(cur, title, primary_artist_id, year=rel_year)
    release_id = new_ulid()
    cur.execute(
        'INSERT INTO releases (id, slug, title, primary_artist_id, type,'
        ' release_date, release_year, label, album_art_url, album_art_source,'
        ' total_tracks, date_source, created_at, updated_at)'
        ' VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
        (release_id, slug, title, primary_artist_id, album_type,
         date_raw or None, rel_year, label or None,
         image_url, 'beatport' if image_url else None,
         total_tracks, 'beatport' if date_raw else None,
         now, now),
    )
    return release_id, True


def upsert_tracks_mb(cur, release_id: str, mb_tracks: list,
                     artist_map: dict, *,
                     no_release_reassign: bool = False) -> 'tuple[int, int]':
    """Upsert tracks from a MusicBrainzRelease's .tracks list.
    Each track dict has: name, duration_ms, _mb_recording_id, _isrcs,
    _disc_number, _track_number, _artist_credit.
    artist_map: {mb_artist_id: our_artist_id}.
    no_release_reassign: if True, skip (don't move) tracks already owned by
      a different release — avoids ping-pong when called from --missing-tracks.
    Returns (created_count, updated_count)."""
    created = updated = 0
    now     = int(time.time())

    for i, t in enumerate(mb_tracks):
        rec_id  = t.get('_mb_recording_id')
        isrcs   = t.get('_isrcs') or []
        isrc    = isrcs[0] if isrcs else None
        title   = t.get('name', '')
        dur     = t.get('duration_ms')
        disc    = t.get('_disc_number') or 1
        tr_num  = t.get('_track_number') or (i + 1)

        row = None
        if rec_id:
            row = cur.execute(
                'SELECT id, title, release_id FROM tracks WHERE mbid = ?', (rec_id,)
            ).fetchone()
        if not row and isrc:
            # isrc is NOT a unique identity key — labels reuse ISRCs across
            # genuinely different recordings (instrumental variants, JP/EN dual-
            # language pressings, remasters). Only trust a cross-release isrc hit
            # as "same track" when the title also matches; otherwise treat it as
            # a distinct recording so it gets its own row instead of absorbing
            # the existing track.
            isrc_row = cur.execute(
                'SELECT id, title, release_id FROM tracks WHERE isrc = ?', (isrc,)
            ).fetchone()
            if isrc_row is not None:
                same_release = isrc_row[2] == release_id
                same_title   = ascii_key(isrc_row[1]) == ascii_key(title)
                if same_release or same_title:
                    row = isrc_row

        if row:
            # Skip tracks owned by a different release when reassignment is forbidden
            if no_release_reassign and row[2] and row[2] != release_id:
                continue
            track_id       = row[0]
            title_to_store = resolve_title(title, row[1])
            cur.execute(
                'UPDATE tracks SET release_id = ?, title = ?, track_number = ?,'
                ' disc_number = ?, duration_ms = ?, isrc = ?, mbid = ?, updated_at = ?'
                ' WHERE id = ?',
                (release_id, title_to_store, tr_num, disc, dur,
                 isrc, rec_id, now, track_id),
            )
            updated += 1
        else:
            track_id       = new_ulid()
            title_to_store = resolve_title(title)
            cur.execute(
                'INSERT INTO tracks (id, title, release_id, track_number, disc_number,'
                ' duration_ms, mbid, isrc, created_at, updated_at)'
                ' VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
                (track_id, title_to_store, release_id, tr_num, disc,
                 dur, rec_id, isrc, now, now),
            )
            created += 1

        cur.execute('DELETE FROM track_artists WHERE track_id = ?', (track_id,))
        for j, credit in enumerate(t.get('_artist_credit') or []):
            if not isinstance(credit, dict) or 'artist' not in credit:
                continue
            our_id = artist_map.get(credit['artist'].get('id', ''))
            if our_id:
                try:
                    cur.execute(
                        'INSERT INTO track_artists (track_id, artist_id, role)'
                        ' VALUES (?, ?, ?)',
                        (track_id, our_id, 'main' if j == 0 else 'featured'),
                    )
                except sqlite3.IntegrityError:
                    pass

    return created, updated


def populate_genre_relations(conn: sqlite3.Connection, tree_path: str) -> tuple[int, int]:
    """Parse a tab-indented genre tree file and populate genre_relations.

    Each line's indentation level determines its depth; the immediate parent
    is the nearest ancestor at depth-1.  A genre can appear multiple times
    under different parents — each occurrence creates a distinct relation row.

    Only inserts relations where both parent and child exist in the genres table.
    Returns (inserted, skipped_unknown) counts.
    """
    # Build name → aoty_id lookup from DB
    name_to_id = {
        row[0]: row[1]
        for row in conn.execute('SELECT name, aoty_id FROM genres').fetchall()
    }

    # Parse tree into (depth, name) pairs
    entries = []
    with open(tree_path, encoding='utf-8') as f:
        for line in f:
            stripped = line.rstrip('\n')
            if not stripped.strip():
                continue
            depth = len(stripped) - len(stripped.lstrip('\t'))
            name  = stripped.strip()
            entries.append((depth, name))

    # Walk entries, maintaining a parent-stack keyed by depth
    inserted       = 0
    skipped        = 0
    # depth → name
    parent_stack   = {}

    for depth, name in entries:
        parent_stack[depth] = name
        # Remove any stale deeper entries
        for d in list(parent_stack):
            if d > depth:
                del parent_stack[d]

        if depth == 0:
            # top-level genre — no parent to link
            continue

        parent_name = parent_stack.get(depth - 1)
        if not parent_name:
            continue

        parent_id = name_to_id.get(parent_name)
        child_id  = name_to_id.get(name)

        if parent_id is None or child_id is None:
            skipped += 1
            continue

        try:
            conn.execute(
                'INSERT OR IGNORE INTO genre_relations (parent_aoty_id, child_aoty_id)'
                ' VALUES (?, ?)',
                (parent_id, child_id),
            )
            inserted += 1
        except sqlite3.IntegrityError:
            pass

    conn.commit()
    return inserted, skipped


# ── AOTY / Wikipedia DB persistence ───────────────────────────────────────────

def save_aoty_data(conn: sqlite3.Connection, release_id: str, aoty_url: str, data: dict,
                   force: bool = False,
                   overwrite_date: bool = False, overwrite_type: bool = False) -> None:
    """Persist AOTY scrape data for a release.

    Pass force=True to overwrite all existing values, or use the granular
    overwrite_date / overwrite_type booleans for partial control.
    """
    now      = int(time.time())
    existing = conn.execute(
        'SELECT release_date, type, date_source FROM releases WHERE id = ?', (release_id,)
    ).fetchone()
    ex_date   = existing['release_date'] if existing else None
    ex_type   = existing['type']         if existing else None
    ex_source = existing['date_source']  if existing else None

    updates = {'aoty_url': aoty_url, 'updated_at': now}
    if data['release_date'] and (force or overwrite_date
            or _should_update_date(ex_date, ex_source, data['release_date'], 'aoty')):
        updates['release_date'] = data['release_date']
        updates['release_year'] = data['release_year']
        updates['date_source']  = 'aoty'
    if data['type'] and (force or overwrite_type or not ex_type):
        updates['type'] = data['type']
        if data['type_secondary'] is not None:
            updates['type_secondary'] = data['type_secondary']
    if data['score_critic']   is not None: updates['aoty_score_critic']   = data['score_critic']
    if data['score_user']     is not None: updates['aoty_score_user']     = data['score_user']
    if data['ratings_critic'] is not None: updates['aoty_ratings_critic'] = data['ratings_critic']
    if data['ratings_user']   is not None: updates['aoty_ratings_user']   = data['ratings_user']

    if updates:
        set_clause = ', '.join(f'{k} = ?' for k in updates)
        conn.execute(f'UPDATE releases SET {set_clause} WHERE id = ?',
                     (*updates.values(), release_id))

    for aoty_id, name, slug, is_primary in data['genres']:
        conn.execute(
            'INSERT INTO genres (aoty_id, name, slug) VALUES (?, ?, ?)'
            ' ON CONFLICT(aoty_id) DO UPDATE SET name = excluded.name, slug = excluded.slug',
            (aoty_id, name, slug)
        )
        conn.execute(
            'INSERT INTO release_genres (release_id, aoty_genre_id, is_primary) VALUES (?, ?, ?)'
            ' ON CONFLICT(release_id, aoty_genre_id) DO UPDATE SET is_primary = excluded.is_primary',
            (release_id, aoty_id, int(is_primary))
        )

    conn.commit()


def save_release_date(conn: sqlite3.Connection, release_id: str, date_str: str,
                      wiki_page_id: 'int | None' = None, source: str = 'musicbrainz') -> bool:
    """Write a date to releases, respecting precision and source priority.

    Returns True if the date was actually written, False if it was skipped
    because an existing date took priority.  source='manual' always wins.
    """
    if source != 'manual':
        row = conn.execute(
            'SELECT release_date, date_source FROM releases WHERE id = ?', (release_id,)
        ).fetchone()
        if row and not _should_update_date(row['release_date'], row['date_source'], date_str, source):
            return False
    year    = int(date_str[:4]) if date_str else None
    updates = {'release_date': date_str, 'release_year': year,
               'date_source': source, 'updated_at': int(time.time())}
    set_clause = ', '.join(f'{k} = ?' for k in updates)
    conn.execute(f'UPDATE releases SET {set_clause} WHERE id = ?', (*updates.values(), release_id))
    if wiki_page_id:
        upsert_external_link(conn, EL_RELEASE, release_id, EL_SVC_WIKIPEDIA, str(wiki_page_id))
    conn.commit()
    return True


# ── Listen matching ────────────────────────────────────────────────────────────
#
# Decision order: sweep with `rematch_all()` first for cheap wins; use
# `bulk_rematch_by_name(conn, [release_id], artist, album)` for a specific
# already-identified release/candidate; the four underlying functions below
# are kept as separate entry points for callers who need finer control over
# which pass runs, but `rematch_all()` is the one to reach for by default.

def rematch_all(conn: sqlite3.Connection) -> dict:
    """Run the three DB-wide rematch sweeps in the discovered effective order.

    Order: MBID-based (`bulk_rematch`), then alias-based
    (`bulk_rematch_by_aliases`), then title-based (`bulk_rematch_by_title`).
    This is the "resolve everything easy first" pass to run before falling
    back to `bulk_rematch_by_name` for specific already-identified candidates.
    """
    n_mbid = bulk_rematch(conn)
    n_aliases = bulk_rematch_by_aliases(conn)
    n_title = bulk_rematch_by_title(conn)
    return {
        'mbid': n_mbid,
        'aliases': n_aliases,
        'title': n_title,
        'total': n_mbid + n_aliases + n_title,
    }


def bulk_rematch(conn: sqlite3.Connection) -> int:
    """Match unresolved listens to catalog tracks via MBID.

    raw_source_id holds the track MBID for ~76% of scrobbles; the rest use
    artist|||track keys which require name-based matching.
    Returns the count of newly matched listens.
    """
    cur = conn.execute('''
        UPDATE listens
        SET track_id = (
            SELECT t.id FROM tracks t
            WHERE t.mbid = listens.raw_source_id
        )
        WHERE track_id IS NULL
          AND raw_source_id GLOB '????????-????-????-????-????????????'
          AND EXISTS (
              SELECT 1 FROM tracks t WHERE t.mbid = listens.raw_source_id
          )
    ''')
    conn.commit()
    return cur.rowcount


def bulk_rematch_by_name(conn: sqlite3.Connection,
                         release_ids: list,
                         raw_artist: str | None = None,
                         raw_album: str | None = None) -> int:
    """Name-based listen matching for tracks without MBIDs.

    Scopes to listens whose raw_artist_name matches a release's OWN artists
    (or any known alias) — computed and applied per release_id, never pooled
    across release_ids — then joins on normalised track title using three
    phases:
      Phase 1 (SQL): apostrophe variants, feat. credits, mix suffixes.
      Phase 2 (Python): ETI-normalised clean-title comparison.
      Phase 3 (Python): fuzzy ascii_key ratio (threshold 0.85).

    IMPORTANT: release_ids belonging to different artists must never be
    passed to a single call expecting shared scoping — each release_id's
    valid-artist-name set is computed independently and a listen can only
    match a track whose own release credits that listen's raw_artist_name.
    Passing e.g. a canonical + deluxe pair of the SAME artist is fine and
    is what this is designed for; passing unrelated artists' release_ids
    together just runs each one through this independently (no bleed-over).

    raw_artist and raw_album are optional seeds for the filter. When raw_album
    is None the album-name filter is omitted so all unmatched listens by the
    matching artists are considered — useful for forced single-release matching.

    Returns the count of newly matched listens.
    """
    if not release_ids:
        return 0

    # SQLite's create_function() overwrites the same name on repeated calls,
    # so register once per call, not once per release_id in the loop below.
    conn.create_function('_ulower', 1, lambda s: s.lower() if s else '')

    total = 0
    for release_id in release_ids:
        total += _rematch_by_name_one_release(conn, release_id, raw_artist, raw_album)
    return total


def _rematch_by_name_one_release(conn: sqlite3.Connection,
                                 release_id: str,
                                 raw_artist: str | None,
                                 raw_album: str | None) -> int:
    """Single-release worker for bulk_rematch_by_name — see that docstring.
    Computes this release's OWN valid artist-name set (credited artists +
    their aliases + the release's primary_artist_id) and only matches
    listens whose raw_artist_name is in that set."""
    release_ids = [release_id]

    rph = ','.join('?' * len(release_ids))

    # Collect canonical artist names + aliases. Include both Unicode-lowercased
    # and ASCII-normalized (accent-stripped) forms so that e.g. "ROSALIA" and
    # "ROSALÍA" both match scrobbles regardless of how the user typed the name.
    def _name_forms(s: str):
        return {s.lower(), normalize_text(s)}

    artist_name_set: set = set()
    if raw_artist is not None:
        artist_name_set |= _name_forms(raw_artist)
    rows = conn.execute(f'''
        SELECT DISTINCT a.name, aa.alias
        FROM   artists a
        JOIN   track_artists ta ON ta.artist_id = a.id
        JOIN   tracks t         ON t.id = ta.track_id
        LEFT   JOIN artist_aliases aa ON aa.artist_id = a.id
        WHERE  t.release_id IN ({rph})
    ''', release_ids).fetchall()
    for r in rows:
        if r['name']:
            artist_name_set |= _name_forms(r['name'])
        if r['alias']:
            artist_name_set |= _name_forms(r['alias'])
    # release_artists credits (e.g. compilation/collab primary artists that
    # may not appear in track_artists) and the release's own primary_artist —
    # both are valid credits even if track_artists doesn't separately list them
    # (¥$ is primary_artist_id on VULTURES but only Ye/Ty Dolla $ign are in
    # track_artists).
    rows = conn.execute(f'''
        SELECT DISTINCT a.name, aa.alias
        FROM   release_artists ra
        JOIN   artists a ON a.id = ra.artist_id
        LEFT   JOIN artist_aliases aa ON aa.artist_id = a.id
        WHERE  ra.release_id IN ({rph})
    ''', release_ids).fetchall()
    for r in rows:
        if r['name']:
            artist_name_set |= _name_forms(r['name'])
        if r['alias']:
            artist_name_set |= _name_forms(r['alias'])
    rows = conn.execute(f'''
        SELECT DISTINCT a.name, aa.alias
        FROM   releases r
        JOIN   artists a ON a.id = r.primary_artist_id
        LEFT   JOIN artist_aliases aa ON aa.artist_id = a.id
        WHERE  r.id IN ({rph})
    ''', release_ids).fetchall()
    for r in rows:
        if r['name']:
            artist_name_set |= _name_forms(r['name'])
        if r['alias']:
            artist_name_set |= _name_forms(r['alias'])

    if not artist_name_set:
        # no artists found for this release
        return 0

    aph = ','.join('?' * len(artist_name_set))
    artist_names = list(artist_name_set)

    # Album filter — omitted in forced-match mode (raw_album is None)
    album_clause = "AND lower(raw_album_name) = lower(?)" if raw_album is not None else ""
    album_params = [raw_album] if raw_album is not None else []

    def _n(col):
        return f"REPLACE(REPLACE(lower({col}), char(8217), char(39)), '&', ' and ')"

    def _bare(col):
        nc = _n(col)
        return (f"CASE WHEN instr({nc}, ' (feat.') > 0"
                f" THEN trim(substr({col}, 1, instr({nc}, ' (feat.') - 1))"
                f" ELSE {col} END")

    def _strip_feat(col):
        """Strip any featured-artist credit from col (all formats: 'featuring X',
        ' feat. X' without parens, '(feat. X)' — covers raw scrobble variations).
        Uses _n(col) for both position lookup AND substr to avoid offset drift
        when '&' expansion changes string length."""
        nc = _n(col)
        bare_nc = (f"CASE WHEN instr({nc}, ' (feat.') > 0"
                   f" THEN trim(substr({nc}, 1, instr({nc}, ' (feat.') - 1))"
                   f" ELSE {nc} END")
        return (f"CASE "
                f"WHEN instr({nc}, ' featuring ') > 0 "
                f"THEN trim(substr({nc}, 1, instr({nc}, ' featuring ') - 1)) "
                f"WHEN instr({nc}, ' feat. ') > 0 "
                f"THEN trim(substr({nc}, 1, instr({nc}, ' feat. ') - 1)) "
                f"ELSE {bare_nc} END")

    def _match(db_col, raw_col):
        return (f"({_n(db_col)} = {_n(raw_col)}"
                f" OR {_n(_bare(db_col))} = {_n(raw_col)}"
                f" OR {_n(db_col)} = {_n(_strip_feat(raw_col))}"
                f")")

    title_match = _match('t.title', 'listens.raw_track_name')

    cur = conn.execute(f'''
        UPDATE listens
        SET track_id = (
            SELECT t.id FROM tracks t
            WHERE  t.release_id IN ({rph})
              AND  {title_match}
            LIMIT 1
        )
        WHERE track_id IS NULL
          AND _ulower(raw_artist_name) IN ({aph})
          {album_clause}
          AND raw_track_name IS NOT NULL
          AND EXISTS (
              SELECT 1 FROM tracks t
              WHERE  t.release_id IN ({rph})
                AND  {title_match}
          )
    ''', [*release_ids, *artist_names, *album_params, *release_ids])
    conn.commit()
    sql_matched = cur.rowcount

    # Phase 2: ETI-normalised matching (normalize both sides to MB parenthetical format)
    db_tracks = conn.execute(
        f'SELECT id, title FROM tracks WHERE release_id IN ({rph})', release_ids
    ).fetchall()

    eti_map = {}
    clean_map = {}
    for t in db_tracks:
        k = _mb_key(t['title'])
        # skip non-ASCII-only titles (empty key = unsafe catch-all)
        if k:
            eti_map.setdefault(k, t['id'])
        ck = _clean_key(t['title'])
        if ck:
            clean_map.setdefault(ck, t['id'])

    unmatched = conn.execute(f'''
        SELECT id, raw_track_name FROM listens
        WHERE  track_id IS NULL
          AND  _ulower(raw_artist_name) IN ({aph})
          {album_clause}
          AND  raw_track_name IS NOT NULL
    ''', [*artist_names, *album_params]).fetchall()

    eti_matched = 0
    for listen in unmatched:
        track_id = (eti_map.get(_mb_key(listen['raw_track_name']))
                    or clean_map.get(_clean_key(listen['raw_track_name'])))
        if track_id:
            conn.execute('UPDATE listens SET track_id = ? WHERE id = ?',
                         [track_id, listen['id']])
            eti_matched += 1
    if eti_matched:
        conn.commit()

    # Phase 3: fuzzy ascii_key matching (full MB-normalized title, not stripped clean title)
    # rapidfuzz uses 0-100 scale
    _FUZZY_THRESHOLD = 85
    fuzzy_map = {}
    for t in db_tracks:
        k = _mb_key(t['title'])
        # skip non-ASCII-only titles
        if k:
            fuzzy_map.setdefault(k, t['id'])

    still_unmatched = conn.execute(f'''
        SELECT id, raw_track_name FROM listens
        WHERE  track_id IS NULL
          AND  _ulower(raw_artist_name) IN ({aph})
          {album_clause}
          AND  raw_track_name IS NOT NULL
    ''', [*artist_names, *album_params]).fetchall()

    fuzzy_matched = 0
    if still_unmatched and fuzzy_map:
        try:
            from rapidfuzz import process as _rfprocess, fuzz as _rffuzz
            _use_rapidfuzz = True
        except ImportError:
            _use_rapidfuzz = False

        fuzzy_keys = list(fuzzy_map.keys())
        for listen in still_unmatched:
            raw_key = _mb_key(listen['raw_track_name'])
            if not raw_key:
                continue
            if _use_rapidfuzz:
                result = _rfprocess.extractOne(
                    raw_key, fuzzy_keys,
                    scorer=_rffuzz.ratio,
                    score_cutoff=_FUZZY_THRESHOLD,
                )
                if result:
                    best_id = fuzzy_map[result[0]]
                    conn.execute('UPDATE listens SET track_id = ? WHERE id = ?',
                                 [best_id, listen['id']])
                    fuzzy_matched += 1
            else:
                best_ratio, best_id = 0.0, None
                for db_key, tid in fuzzy_map.items():
                    ratio = difflib.SequenceMatcher(None, raw_key, db_key).ratio() * 100
                    if ratio > best_ratio:
                        best_ratio, best_id = ratio, tid
                if best_ratio >= _FUZZY_THRESHOLD and best_id:
                    conn.execute('UPDATE listens SET track_id = ? WHERE id = ?',
                                 [best_id, listen['id']])
                    fuzzy_matched += 1
    if fuzzy_matched:
        conn.commit()

    return sql_matched + eti_matched + fuzzy_matched


# ── Track variant linking ──────────────────────────────────────────────────────

def link_track_variant(conn: sqlite3.Connection, canonical_id: str,
                       variant_id: str, variant_type: 'str | None') -> int:
    """
    Declare variant_id as a variant of canonical_id.

    - Moves listens from variant to canonical.
    - Sets variant.hidden = 1, canonical_track_id, track_variant_type.

    Returns number of listens moved.

    Invariant: canonical_id must not itself have a canonical_track_id (no chains).
    """
    row = conn.execute(
        'SELECT canonical_track_id FROM tracks WHERE id = ?', (canonical_id,)
    ).fetchone()
    if row and row[0]:
        raise ValueError(
            f'canonical track {canonical_id} already points to {row[0]} — no chaining allowed'
        )

    moved = conn.execute(
        'UPDATE listens SET track_id = ? WHERE track_id = ?',
        (canonical_id, variant_id),
    ).rowcount

    now = int(time.time())
    conn.execute(
        '''UPDATE tracks
              SET hidden = 1,
                  canonical_track_id = ?,
                  track_variant_type = ?,
                  updated_at = ?
            WHERE id = ?''',
        (canonical_id, variant_type, now, variant_id),
    )
    return moved


def _fetch_unresolved_listens(conn: sqlite3.Connection) -> list:
    """Fetch listens still needing a track match, with all three raw fields
    present (required by every name/alias/title matching pass)."""
    return conn.execute('''
        SELECT id, raw_track_name, raw_artist_name, raw_album_name
        FROM listens
        WHERE track_id IS NULL
          AND raw_track_name IS NOT NULL
          AND raw_artist_name IS NOT NULL
          AND raw_album_name IS NOT NULL
    ''').fetchall()


def _apply_listen_matches(conn: sqlite3.Connection, updates: list) -> int:
    """Write (track_id, listen_id) pairs to listens.track_id and commit.
    Returns the number of rows updated."""
    if updates:
        conn.executemany('UPDATE listens SET track_id = ? WHERE id = ?', updates)
        conn.commit()
    return len(updates)


def bulk_rematch_by_title(conn: sqlite3.Connection) -> int:
    """Match unresolved listens where raw names match canonical track/release/artist titles directly.

    Covers cases where the scrobble uses the exact DB title (e.g. Japanese
    releases scrobbled in Japanese script) that bulk_rematch_by_aliases misses
    because the canonical title isn't stored as an alias.
    Returns count of newly matched listens.
    """

    # Build lookup: (norm_artist, norm_album, norm_track) -> track_id
    rows = conn.execute(f'''
        SELECT t.id, t.title, r.title AS release_title,
               a.name AS artist_name
        FROM   tracks t
        JOIN   releases r ON r.id = t.release_id
        JOIN   {_RELEASE_CREDITS_SQL} rex ON rex.release_id = r.id
        JOIN   artists a ON a.id = rex.artist_id
        WHERE  t.hidden = 0 AND r.hidden = 0
    ''').fetchall()

    lookup: dict[tuple, str] = {}
    for tid, track_title, release_title, artist_name in rows:
        key = (normalize_text(artist_name), normalize_text(release_title), normalize_text(track_title))
        if all(key):
            lookup[key] = tid

    # Also index by artist aliases so e.g. "はっぴいえんど" and "Happy End" both resolve
    alias_rows = conn.execute('''
        SELECT aa.artist_id, aa.alias_norm FROM artist_aliases aa
    ''').fetchall()
    alias_map: dict[str, list[str]] = {}
    for artist_id, alias_norm in alias_rows:
        alias_map.setdefault(artist_id, []).append(alias_norm)

    # Built once up front, not per lookup entry — one SELECT per
    # track-credit row instead would be an N+1 query on a large catalog.
    id_by_name = {
        lower_name: artist_id
        for artist_id, lower_name in conn.execute('SELECT id, lower(name) FROM artists').fetchall()
    }

    # Extend lookup with alias-artist variants
    extra: dict[tuple, str] = {}
    for (norm_artist, norm_album, norm_track), tid in lookup.items():
        artist_id = id_by_name.get(norm_artist)
        if artist_id:
            for alias_norm in alias_map.get(artist_id, []):
                key = (alias_norm, norm_album, norm_track)
                if key not in lookup:
                    extra[key] = tid
    lookup.update(extra)

    if not lookup:
        return 0

    unmatched = _fetch_unresolved_listens(conn)

    updates = []
    for listen_id, raw_track, raw_artist, raw_album in unmatched:
        key = (normalize_text(raw_artist), normalize_text(raw_album), normalize_text(raw_track))
        track_id = lookup.get(key)
        if track_id:
            updates.append((track_id, listen_id))

    return _apply_listen_matches(conn, updates)


def title_then_alias_match(raw_album_norm: str, title_norm: str, alias_norms: list) -> bool:
    """Check whether a raw scrobble album name looks like "<title> ... <alias>".

    Handles bilingual concatenated titles like "東方紅魔郷 〜 Embodiment of Scarlet
    Devil" for a release stored as title="東方紅魔郷" with alias="Embodiment of
    Scarlet Devil" — some scrobblers send the full native-name + translation
    string as the album tag rather than either half alone.

    Order matters (title must appear at/before the alias, not just anywhere) to
    avoid false positives from short/generic aliases matching unrelated raw
    album strings. Both inputs are expected pre-normalized (normalize_text).
    """
    if not title_norm or not raw_album_norm:
        return False
    title_pos = raw_album_norm.find(title_norm)
    if title_pos == -1:
        return False
    after_title = raw_album_norm[title_pos + len(title_norm):]
    return any(alias_norm and alias_norm in after_title for alias_norm in alias_norms)


# release_artists only holds explicit credits (collabs, splits); most releases
# hang their artist off primary_artist_id, so both sources are needed. Many
# soundtrack releases also credit a composer only at the track level (e.g. a
# featured co-composer on one track, not the whole release) — track_artists
# is unioned in too, or that composer's aliases never enter the candidate set
# for the release at all.
_RELEASE_CREDITS_SQL = '''(
    SELECT release_id, artist_id FROM release_artists
    UNION
    SELECT id, primary_artist_id FROM releases WHERE primary_artist_id IS NOT NULL
    UNION
    SELECT t.release_id, ta.artist_id FROM track_artists ta JOIN tracks t ON t.id = ta.track_id
)'''


def bulk_rematch_by_aliases(conn: sqlite3.Connection) -> int:
    """Match unresolved listens via track_aliases + artist_aliases + release_aliases.

    Three lookup passes, all requiring artist + release to agree via alias_norm:
      Phase 1: track_aliases.alias_norm (handles retitled/alternate track names).
      Phase 2: plain tracks.title (normalize_text'd) — covers releases with a
        release_aliases entry (e.g. "Cross" for a release titled "✝") but no
        per-track aliases, which is the common case.
      Phase 3: title_then_alias_match — for releases stored under a native-
        language title with an English alias, where the raw scrobble album
        concatenates both ("<title> ~ <alias>").
    Returns count of newly matched listens.
    """

    # Build lookup: (artist_norm, release_norm, track_norm) -> track_id
    lookup: dict[tuple, str] = {}

    # Phase 1: track_aliases. Release side isn't required to have a
    # release_aliases entry — most track_aliases live on ordinarily-titled
    # releases (e.g. a scrobbler's alternate parenthetical for one song), so
    # the release's own title is always a valid key alongside any aliases.
    release_aliases_by_id: dict[str, list] = {}
    for release_id, alias_norm in conn.execute(
        'SELECT release_id, alias_norm FROM release_aliases'
    ).fetchall():
        release_aliases_by_id.setdefault(release_id, []).append(alias_norm)

    rows = conn.execute(f'''
        SELECT
            lower(a.name)                            AS artist_name_norm,
            aa.alias_norm                            AS artist_alias_norm,
            r.id                                      AS release_id,
            r.title                                   AS release_title,
            ta.alias_norm                            AS track_norm,
            ta.track_id
        FROM   track_aliases  ta
        JOIN   tracks         t   ON t.id          = ta.track_id
        JOIN   releases       r   ON r.id          = t.release_id
        JOIN   {_RELEASE_CREDITS_SQL} rex ON rex.release_id = r.id
        JOIN   artists         a  ON a.id           = rex.artist_id
        LEFT JOIN artist_aliases aa ON aa.artist_id = a.id
    ''').fetchall()
    for artist_name_norm, artist_alias_norm, release_id, release_title, track_norm, track_id in rows:
        if not track_norm:
            continue
        release_norms = [normalize_text(release_title)] + release_aliases_by_id.get(release_id, [])
        for artist_norm in filter(None, (artist_name_norm, artist_alias_norm)):
            for release_norm in filter(None, release_norms):
                lookup[(artist_norm, release_norm, track_norm)] = track_id

    # Phase 2: plain track titles, for releases that only have a release_aliases
    # entry (no per-track aliases needed — the track's own title normalizes fine).
    rows = conn.execute(f'''
        SELECT
            lower(a.name)                            AS artist_name_norm,
            aa.alias_norm                            AS artist_alias_norm,
            ra.alias_norm                            AS release_norm,
            t.title                                  AS track_title,
            t.id                                     AS track_id
        FROM   tracks         t
        JOIN   releases       r   ON r.id          = t.release_id
        JOIN   release_aliases ra ON ra.release_id  = r.id
        JOIN   {_RELEASE_CREDITS_SQL} rex ON rex.release_id = r.id
        JOIN   artists         a  ON a.id           = rex.artist_id
        LEFT JOIN artist_aliases aa ON aa.artist_id = a.id
    ''').fetchall()
    for artist_name_norm, artist_alias_norm, release_norm, track_title, track_id in rows:
        if not (release_norm and track_title):
            continue
        key_track = normalize_text(track_title)
        for artist_norm in filter(None, (artist_name_norm, artist_alias_norm)):
            lookup.setdefault((artist_norm, release_norm, key_track), track_id)

    unmatched = _fetch_unresolved_listens(conn)

    updates = []
    still_unmatched = []
    for listen_id, raw_track, raw_artist, raw_album in unmatched:
        key = (normalize_text(raw_artist), normalize_text(raw_album), normalize_text(raw_track))
        track_id = lookup.get(key)
        if track_id:
            updates.append((track_id, listen_id))
        else:
            still_unmatched.append((listen_id, raw_track, raw_artist, raw_album))

    # Phase 3: title_then_alias_match. Build per-artist release candidates —
    # each release's title, its aliases, and a track lookup (alias_norm/title_norm
    # -> track_id) — then for listens phases 1-2 couldn't place, check whether
    # raw_album looks like "<title> ... <alias>" for a same-artist release.
    if still_unmatched:
        release_rows = conn.execute(f'''
            SELECT
                lower(a.name)     AS artist_name_norm,
                aa.alias_norm     AS artist_alias_norm,
                r.id              AS release_id,
                r.title           AS release_title
            FROM   releases        r
            JOIN   {_RELEASE_CREDITS_SQL} rex ON rex.release_id = r.id
            JOIN   artists         a   ON a.id           = rex.artist_id
            LEFT JOIN artist_aliases aa ON aa.artist_id  = a.id
            WHERE  r.hidden = 0
        ''').fetchall()

        release_aliases_by_id: dict[str, list] = {}
        for release_id, alias, alias_norm in conn.execute(
            'SELECT release_id, alias, alias_norm FROM release_aliases'
        ).fetchall():
            release_aliases_by_id.setdefault(release_id, []).append(alias_norm or normalize_text(alias))

        # artist_norm -> list of (title_norm, alias_norms, release_id)
        candidates_by_artist: dict[str, list] = {}
        seen_release_per_artist = set()
        for artist_name_norm, artist_alias_norm, release_id, release_title in release_rows:
            title_norm = normalize_text(release_title)
            alias_norms = release_aliases_by_id.get(release_id, [])
            for artist_norm in filter(None, (artist_name_norm, artist_alias_norm)):
                dedup_key = (artist_norm, release_id)
                if dedup_key in seen_release_per_artist:
                    continue
                seen_release_per_artist.add(dedup_key)
                candidates_by_artist.setdefault(artist_norm, []).append(
                    (title_norm, alias_norms, release_id)
                )

        # track lookup within a release: (release_id, track_norm) -> track_id,
        # covering both track_aliases and plain titles.
        track_lookup: dict[tuple, str] = {}
        for release_id, alias_norm, track_id in conn.execute(
            'SELECT t.release_id, ta.alias_norm, ta.track_id FROM track_aliases ta JOIN tracks t ON t.id = ta.track_id'
        ).fetchall():
            track_lookup.setdefault((release_id, alias_norm), track_id)
        for release_id, title, track_id in conn.execute(
            'SELECT release_id, title, id FROM tracks'
        ).fetchall():
            track_lookup.setdefault((release_id, normalize_text(title)), track_id)

        for listen_id, raw_track, raw_artist, raw_album in still_unmatched:
            artist_norm = normalize_text(raw_artist)
            candidates = candidates_by_artist.get(artist_norm)
            if not candidates:
                continue
            raw_album_norm = normalize_text(raw_album)
            raw_track_norm = normalize_text(raw_track)
            for title_norm, alias_norms, release_id in candidates:
                if not title_then_alias_match(raw_album_norm, title_norm, alias_norms):
                    continue
                track_id = track_lookup.get((release_id, raw_track_norm))
                if track_id:
                    updates.append((track_id, listen_id))
                    break

    return _apply_listen_matches(conn, updates)


def _numbered_sequel_diff(a: str, b: str) -> bool:
    """True if one of a/b is the other plus a bare number (e.g. 'run the
    jewels' vs 'run the jewels 4') -- a numbered sequel/volume, not an
    edition suffix, so substring containment must not treat it as a match.
    Real Discogs collision found: 'Run The Jewels 4' substring-matched
    'Run the Jewels' this way and silently linked the wrong release."""
    shorter, longer = (a, b) if len(a) <= len(b) else (b, a)
    idx = longer.find(shorter)
    if idx == -1:
        return False
    remainder = (longer[:idx] + longer[idx + len(shorter):]).strip()
    return bool(remainder) and all(c.isdigit() or c.isspace() for c in remainder)


def db_search_releases(conn: sqlite3.Connection, artist: str, album: str) -> list:
    """Search the catalog for releases matching raw scrobble artist/album strings.

    Uses ascii_key comparison (strips all punctuation + lowercase) so hyphen
    variants, apostrophe differences, and accent variations don't block a hit.
    Falls back to normalize_text for non-Latin titles where ascii_key returns
    an empty string (which would otherwise match every row).
    Also checks release_aliases (e.g. a release titled "✝" with a "Cross"
    alias) so scrobbles using a variant/spelled-out album name still match —
    a release_aliases hit is treated the same as an exact title match.
    Returns a list of row dicts.
    """
    key_album  = ascii_key(album)
    key_artist = ascii_key(artist)
    norm_album  = normalize_text(album)
    norm_artist = normalize_text(artist)
    # ascii_key produced nothing — title is non-Latin
    use_norm = not key_album

    rows = conn.execute('''
        SELECT r.id, r.title, r.release_date, r.type, r.type_secondary,
               a.name                                                AS artist_name,
               COUNT(t.id)                                          AS track_count,
               SUM(CASE WHEN t.is_explicit = 1 THEN 1 ELSE 0 END)  AS explicit_count
        FROM   releases r
        LEFT JOIN artists  a  ON a.id  = r.primary_artist_id
        LEFT JOIN tracks   t  ON t.release_id = r.id AND t.hidden = 0
        WHERE  r.hidden = 0
        GROUP  BY r.id
    ''').fetchall()

    # Preload alias rows keyed by release_id — cheap since release_aliases is small.
    aliases_by_release: dict[str, list[str]] = {}
    for release_id, alias, alias_norm in conn.execute(
        'SELECT release_id, alias, alias_norm FROM release_aliases'
    ).fetchall():
        aliases_by_release.setdefault(release_id, []).append(alias_norm or normalize_text(alias))

    # Preload artist aliases keyed by lower(artist name) — same idea as the
    # release-alias preload above, avoiding a per-row subquery.
    artist_aliases_by_name: dict[str, list[str]] = {}
    for name_lower, alias_norm in conn.execute('''
        SELECT lower(a.name), aa.alias_norm
        FROM   artists a
        JOIN   artist_aliases aa ON aa.artist_id = a.id
    ''').fetchall():
        artist_aliases_by_name.setdefault(name_lower, []).append(alias_norm)

    def _artist_name_forms(artist_name: 'str | None') -> list:
        names = [normalize_text(artist_name or '')]
        names += artist_aliases_by_name.get((artist_name or '').lower(), [])
        return names

    results = []
    for row in rows:
        row = dict(row)
        release_aliases = aliases_by_release.get(row['id'], [])
        if use_norm:
            # Non-Latin album: require exact normalize_text match on title or alias
            if normalize_text(row['title']) != norm_album and norm_album not in release_aliases:
                continue
            # Artist: try normalize_text on name and aliases
            artist_names = _artist_name_forms(row['artist_name'])
            if norm_artist and not any(norm_artist == n for n in artist_names):
                continue
        else:
            row_key = ascii_key(row['title'])
            if row_key and (row_key == key_album or norm_album in release_aliases):
                results.append(row)
                continue
            elif row_key and (key_album in row_key or row_key in key_album) \
                    and not _numbered_sequel_diff(key_album, row_key):
                if row['artist_name'] and key_artist in ascii_key(row['artist_name']):
                    results.append(row)
                    continue
            # title_then_alias_match fallback — for a release stored under a
            # native-language title (row_key empty, since ascii_key strips
            # non-Latin scripts) whose raw scrobble album concatenates the
            # native title and an English alias, e.g. "東方紅魔郷 〜
            # Embodiment of Scarlet Devil" for title="東方紅魔郷",
            # alias="Embodiment of Scarlet Devil". Also matches on artist
            # aliases, not just the artist's stored name, since such
            # releases' scrobbles often use an alias.
            if title_then_alias_match(norm_album, normalize_text(row['title']), release_aliases):
                artist_names = _artist_name_forms(row['artist_name'])
                if not norm_artist or any(norm_artist == n for n in artist_names):
                    results.append(row)
                    continue
            continue
        results.append(row)
    return results


def resolve_artist(conn: sqlite3.Connection, key: str) -> 'sqlite3.Row | None':
    """Look up an artist by internal ID, slug, Spotify ID, or name (case-insensitive).

    Tries exact matches in order: ULID → slug → Spotify ID → lowercase name.
    Returns a sqlite3.Row with at minimum (id, name), or None if not found.
    """
    return (
        conn.execute('SELECT id, name FROM artists WHERE id = ?',                 [key]).fetchone() or
        conn.execute('SELECT id, name FROM artists WHERE slug = ?',               [key]).fetchone() or
        conn.execute('SELECT id, name FROM artists WHERE spotify_id = ?',         [key]).fetchone() or
        conn.execute('SELECT id, name FROM artists WHERE lower(name) = lower(?)', [key]).fetchone()
    )


@contextmanager
def managed_db(db_path: str):
    """Open DB, run init_schema, yield conn, always close on exit.

    Use this for any command that needs a connection:

        with managed_db(args.db or DB_PATH) as conn:
            ...

    For interactive commands that want to print a summary even on Ctrl+C, wrap
    the whole block in ``try/except KeyboardInterrupt`` outside the ``with``:

        updated = skipped = 0
        try:
            with managed_db(args.db or DB_PATH) as conn:
                ...
        except KeyboardInterrupt:
            pass
        console.rule(style='dim')
        console.print(f'  [dim]Updated: {updated} · Skipped: {skipped}[/dim]')
    """
    conn = open_db(db_path)
    init_schema(conn)
    try:
        yield conn
        # Commit any work the caller left pending, so a forgotten commit
        # doesn't discard it.
        if conn.in_transaction:
            conn.commit()
    except BaseException:
        # Explicit rollback so a partially applied multi-statement change is
        # never left half-written. Covers KeyboardInterrupt and SystemExit too,
        # which is why this catches BaseException.
        try:
            if conn.in_transaction:
                conn.rollback()
        except Exception:
            pass
        raise
    finally:
        conn.close()
