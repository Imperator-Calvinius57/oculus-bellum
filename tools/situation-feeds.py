# Live feeds for the "Monitoring the situation" dashboard (research/situation/index.html).
# No keys needed. Every source is optional: one that fails is listed in LIVE.status and the rest still write.
#   python research/tools/situation-feeds.py          -> research/situation/data/live.js (+ frontline.js)
# Sources: Google News RSS searches + outlet RSS feeds, public Telegram channel previews (t.me/s),
# Bluesky author feeds, Mastodon hashtags + journa.host, Lemmy search, GDELT 2.0 event files (rolling 24 h),
# NASA FIRMS VIIRS 24 h fire hotspots, adsb.lol military aircraft, Yahoo Finance quotes, DeepStateMap front line.
import csv, html, io, json, os, re, sys, time, zipfile, urllib.parse, urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
import xml.etree.ElementTree as ET

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', 'situation'))
DATA = os.path.join(ROOT, 'data')
CACHE = os.path.join(DATA, 'cache')
UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36'
NOW = datetime.now(timezone.utc)
status = {}

THEATERS = {
    'caribbean': r"\bcuba|cuban|havana|guant[aá]namo|venezuel|caracas|maduro|caribbean|puerto rico|southcom|southern spear|d[ií]az-canel|dominican rep|trinidad|florida strait",
    'mideast': r"\biran|tehran|hormuz|irgc|israel|gaza|hezbollah|houthi|yemen|lebanon|\biraq|baghdad|kuwait|bahrain|qatar|saudi|\buae\b|emirat|\boman\b|centcom|persian gulf|red sea|syria|kharg|qeshm|bandar abbas",
    'ukraine': r"ukrain|kyiv|kiev|russia|kremlin|putin|zelensk|donetsk|donbas|kharkiv|zaporizh|crimea|odesa|pokrovsk|kursk|belgorod|black sea|kherson|sumy|dnipro|luhansk|refinery",
    'africa': r"\bsudan|\brsf\b|darfur|khartoum|el fasher|kordofan|el obeid|\bcongo|\bdrc\b|\bm23\b|goma|bukavu|rwanda|\bmali\b|bamako|jnim|burkina|\bniger\b|sahel|somali|shabaab|mogadishu|ethiopia|tigray|amhara|\bfano\b|eritrea|nigeria|boko haram|iswap|mozambique|cabo delgado|libya|\bchad\b|cameroon|africa corps|wagner",
    'colombia': r"colombia|\bfarc|\beln\b|catatumbo|\bcauca\b|\bpetro\b|bogot[aá]|clan del golfo|mordisco|medell[ií]n|\bcali\b|guaviare|nari[ñn]o",
    'papua': r"\bpapua|\bopm\b|tpnpb|jayapura|intan jaya|nduga|puncak|yahukimo|freeport",
    'afpak': r"pakistan|afghan|taliban|\bttp\b|kabul|kandahar|khyber|balochistan|baloch|\bbla\b|durand|torkham|chaman|waziristan|islamabad|peshawar|quetta|tirah",
}
RX = {k: re.compile(v, re.I) for k, v in THEATERS.items()}
# words that make an item about conflict / security rather than, say, sport or business
CONFLICT = re.compile(r"strike|attack|missile|drone|troop|militar|navy|naval|army|forces|war\b|warship|carrier|blockade|clash|killed|bomb|shell|offensive|front|ceasefire|truce|rebel|insurg|militant|jihad|airstrike|air strike|raid|invasion|sanction|tanker|base\b|pentagon|defen[cs]e|weapon|artillery|frontline|ambush|hostage|kidnap|displac|refugee|explosion|fighter jet|intercept|seiz|siege|captur|advance|retreat|occup|coup|junta|guerr|paramilit|armed group|dissident|soldier|marines|special forces|nuclear", re.I)
NOISE = re.compile(r"football|soccer|cricket|recipe|horoscope|celebrity|box office|\bnba\b|\bnfl\b|tennis|fashion|olympic", re.I)


def get(url, timeout=25, binary=False, headers=None):
    h = {'User-Agent': UA, 'Accept-Language': 'en-US,en;q=0.8'}
    if headers: h.update(headers)
    req = urllib.request.Request(url, headers=h)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        b = r.read()
    return b if binary else b.decode('utf-8', 'replace')


def tag(text):
    return [k for k, rx in RX.items() if rx.search(text or '')]


def clean(s, n=None):
    s = html.unescape(re.sub(r'<[^>]+>', ' ', s or ''))
    s = re.sub(r'\s+', ' ', s).strip()
    return s[:n] if n else s


def iso(dt):
    return dt.astimezone(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ') if dt else None


def safe_url(u):
    return u if isinstance(u, str) and re.match(r'^https?://', u) else None


# ------------------------------------------------------------------ news (RSS)
GN = 'https://news.google.com/rss/search?hl=en-US&gl=US&ceid=US:en&q='
GOOGLE = [
    ('caribbean', '(Cuba OR Venezuela OR Caribbean OR Guantanamo) (military OR strike OR Navy OR blockade OR troops OR warship) when:1d'),
    ('mideast', 'Iran (strike OR war OR Hormuz OR IRGC OR blockade OR missile) when:1d'),
    ('mideast', '(Israel OR Houthi OR Hezbollah OR Iraq militia OR Kuwait OR Bahrain) (attack OR strike OR drone) when:1d'),
    ('ukraine', 'Ukraine (front OR offensive OR strike OR drone OR refinery OR missile) when:1d'),
    ('ukraine', 'Russia refinery OR "oil depot" drone attack when:2d'),
    ('africa', '(Sudan OR RSF OR Darfur OR Kordofan OR "El Fasher") when:2d'),
    ('africa', '(Congo OR M23 OR Goma OR Rwanda) (fighting OR rebels OR attack) when:2d'),
    ('africa', '(Mali OR "Burkina Faso" OR Niger OR Sahel OR JNIM) (attack OR jihadist OR junta) when:2d'),
    ('africa', '(Somalia OR al-Shabaab OR Ethiopia OR Tigray OR Nigeria OR "Boko Haram" OR Mozambique) attack when:2d'),
    ('colombia', 'Colombia (FARC OR ELN OR dissidents OR Catatumbo OR Cauca OR "armed groups") when:3d'),
    ('papua', 'Papua (OPM OR TPNPB OR rebels OR separatist OR TNI) when:7d'),
    ('afpak', '(Pakistan Afghanistan border) OR (Pakistan Taliban) OR TTP OR (Balochistan attack) when:2d'),
]
FEEDS = [
    ('BBC', 'https://feeds.bbci.co.uk/news/world/rss.xml'),
    ('Al Jazeera', 'https://www.aljazeera.com/xml/rss/all.xml'),
    ('The Guardian', 'https://www.theguardian.com/world/rss'),
    ('NPR', 'https://feeds.npr.org/1004/rss.xml'),
    ('France 24', 'https://www.france24.com/en/rss'),
    ('DW', 'https://rss.dw.com/rdf/rss-en-world'),
    ('Times of Israel', 'https://www.timesofisrael.com/feed/'),
    ('Kyiv Independent', 'https://kyivindependent.com/news-archive/rss/'),
    ('Ukrainska Pravda', 'https://www.pravda.com.ua/eng/rss/'),
    ('Meduza', 'https://meduza.io/rss/en/all'),
    ('TWZ', 'https://www.twz.com/feed'),
    ('Breaking Defense', 'https://breakingdefense.com/feed/'),
    ('Defense News', 'https://www.defensenews.com/arc/outboundfeeds/rss/?outputType=xml'),
    ('gCaptain', 'https://gcaptain.com/feed/'),
    ('Maritime Executive', 'https://maritime-executive.com/articles.rss'),
    ('Long War Journal', 'https://www.longwarjournal.org/feed'),
    ('Sudan Tribune', 'https://sudantribune.com/feed/'),
    ('Radio Dabanga', 'https://www.dabangasudan.org/en/feed'),
    ('Dawn', 'https://www.dawn.com/feeds/home'),
    ('CiberCuba', 'https://www.cibercuba.com/rss.xml'),
    ('14ymedio', 'https://www.14ymedio.com/rss/'),
]
TOP = re.compile(r'^(Reuters|Associated Press|AP News|Bloomberg|The Wall Street Journal|Financial Times|BBC|The New York Times|The Washington Post|Al Jazeera|The Guardian|NPR|CNN|Axios|Politico|AFP|France 24|DW|The Economist|CBS News|NBC News|ABC News|Times of Israel|Kyiv Independent|TWZ|Breaking Defense|Defense News|USNI News|gCaptain|Long War Journal|Miami Herald|Dawn)$', re.I)


def parse_rss(text, src_default):
    out = []
    root = ET.fromstring(text.encode('utf-8') if isinstance(text, str) else text)
    items = root.findall('.//item') + root.findall('.//{http://purl.org/rss/1.0/}item') + root.findall('.//{http://www.w3.org/2005/Atom}entry')
    for it in items:
        def f(*names):
            for n in names:
                e = it.find(n)
                if e is not None and (e.text or e.get('href')):
                    return e.text if e.text else e.get('href')
            return ''
        title = clean(f('title', '{http://purl.org/rss/1.0/}title', '{http://www.w3.org/2005/Atom}title'))
        link = (f('link', '{http://purl.org/rss/1.0/}link', '{http://www.w3.org/2005/Atom}link') or '').strip()
        pd = f('pubDate', '{http://purl.org/dc/elements/1.1/}date', '{http://www.w3.org/2005/Atom}updated', '{http://www.w3.org/2005/Atom}published')
        desc = clean(f('description', '{http://purl.org/rss/1.0/}description', '{http://www.w3.org/2005/Atom}summary'), 400)
        se = it.find('source')
        src = clean(se.text) if se is not None and se.text else src_default
        if src and title.endswith(' - ' + src):
            title = title[: -len(src) - 3].strip()
        dt = None
        try:
            dt = parsedate_to_datetime(pd)
        except Exception:
            try:
                dt = datetime.fromisoformat(pd.strip().replace('Z', '+00:00'))
            except Exception:
                dt = None
        if dt and dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        out.append({'title': title, 'link': link, 'src': src, 'dt': dt, 'desc': desc})
    return out


def news():
    jobs = [('Google News', GN + urllib.parse.quote(q), th) for th, q in GOOGLE] + [(n, u, None) for n, u in FEEDS]
    def run(job):
        name, url, th = job
        try:
            return job, parse_rss(get(url), name), None
        except Exception as e:
            return job, [], str(e)[:120]
    rows, seen, fails, okn = [], set(), [], 0
    with ThreadPoolExecutor(8) as ex:
        results = list(ex.map(run, jobs))
    for (name, url, th), items, err in results:
        if err:
            fails.append(name if name != 'Google News' else 'Google News (' + (th or '') + ')')
            continue
        okn += 1
        for it in items:
            dt = it['dt']
            if not dt or (NOW - dt).total_seconds() > 72 * 3600 or dt > NOW + timedelta(minutes=30):
                continue
            link = safe_url(it['link'])
            text = it['title'] + ' ' + it['desc']
            if not link or not it['title'] or NOISE.search(it['title']):
                continue
            ths = tag(text)
            if th and th not in ths:
                ths = [th] + ths
            if not ths or (not th and not CONFLICT.search(text)):
                continue
            key = re.sub(r'[^a-z0-9 ]', '', it['title'].lower())[:60]
            if key in seen:
                continue
            seen.add(key)
            rows.append({'t': it['title'], 'u': link, 's': it['src'] or name, 'd': iso(dt), 'th': ths[:3],
                         'top': 1 if TOP.match(it['src'] or '') else 0})
    rows.sort(key=lambda r: r['d'], reverse=True)
    # one story once: drop a headline sharing 60% of its longer words with a newer one already kept
    kept, sets = [], []
    for r in rows:
        w = set(x for x in re.findall(r'[a-z]{4,}', r['t'].lower()))
        if any(len(w & s) >= 4 and len(w & s) >= 0.6 * min(len(w), len(s)) for s in sets):
            continue
        kept.append(r); sets.append(w)
    status['news'] = {'ok': okn, 'failed': fails, 'n': len(kept)}
    return kept[:400]


# ------------------------------------------------------------------ Telegram public channels
TELEGRAM = [
    # channel, label, kind, theaters, language
    ('OSINTdefender', 'OSINTdefender', 'OSINT aggregator', ['all'], 'en'),
    ('warmonitors', 'War Monitor', 'OSINT aggregator', ['all'], 'en'),
    ('ClashReport', 'Clash Report', 'OSINT aggregator', ['all'], 'en'),
    ('rnintel', 'Rerum Novarum', 'OSINT aggregator', ['all'], 'en'),
    ('Middle_East_Spectator', 'Middle East Spectator', 'OSINT aggregator (Axis-leaning)', ['mideast'], 'en'),
    ('manniefabian', "Emanuel Fabian (Times of Israel)", 'Journalist', ['mideast'], 'en'),
    ('IDFofficial', 'Israel Defense Forces', 'Official (Israel)', ['mideast'], 'en'),
    ('presstv', 'Press TV', 'State media (Iran)', ['mideast'], 'en'),
    ('iranintltv', 'Iran International', 'Outlet (Persian)', ['mideast'], 'fa'),
    ('VahidOnline', 'Vahid Online', 'Citizen reports (Persian)', ['mideast'], 'fa'),
    ('bbcpersian', 'BBC Persian', 'Outlet (Persian)', ['mideast'], 'fa'),
    ('radiofarda', 'Radio Farda', 'Outlet (Persian)', ['mideast'], 'fa'),
    ('QudsNen', 'Quds News Network', 'Outlet (Palestinian)', ['mideast'], 'en'),
    ('eltoquecom', 'elTOQUE', 'Independent Cuban media', ['caribbean'], 'es'),
    ('cibercuba', 'CiberCuba', 'Cuban outlet (Miami)', ['caribbean'], 'es'),
    ('periodicocubano', 'Periódico Cubano', 'Cuban outlet', ['caribbean'], 'es'),
    ('DeepStateUA', 'DeepState', 'OSINT (Ukraine)', ['ukraine'], 'uk'),
    ('kpszsu', 'Ukrainian Air Force', 'Official (Ukraine)', ['ukraine'], 'uk'),
    ('ukrpravda_news', 'Ukrainska Pravda', 'Outlet (Ukrainian)', ['ukraine'], 'uk'),
    ('mod_russia_en', 'Russian MoD (EN)', 'Official (Russia)', ['ukraine'], 'en'),
    ('rybar', 'Rybar', 'Russian milblogger', ['ukraine'], 'ru'),
]


def telegram_channel(ch):
    name, label, kind, ths, lang = ch
    h = get('https://t.me/s/' + name, timeout=20)
    posts = []
    for blk in h.split('class="tgme_widget_message_wrap')[1:]:
        m = re.search(r'data-post="([^"]+)"', blk)
        if not m:
            continue
        pid = m.group(1)
        tm = re.search(r'<time datetime="([^"]+)"', blk)
        dt = datetime.fromisoformat(tm.group(1)) if tm else None
        tx = re.search(r'class="tgme_widget_message_text[^"]*"[^>]*>(.*?)</div>', blk, re.S)
        text = clean(re.sub(r'<br\s*/?>', '\n', tx.group(1))) if tx else ''
        img = re.search(r"tgme_widget_message_photo_wrap[^>]*background-image:url\('([^']+)'\)", blk)
        vid = 'tgme_widget_message_video' in blk
        views = re.search(r'tgme_widget_message_views">([^<]+)<', blk)
        if not dt or (NOW - dt).total_seconds() > 48 * 3600 or (not text and not img):
            continue
        tt = tag(text)
        if 'all' not in ths and not tt:
            tt = list(ths)
        if 'all' in ths and not tt:
            continue  # aggregators post about everything: keep only posts naming a theater
        posts.append({'p': 'telegram', 'a': label, 'h': '@' + name, 'k': kind, 'l': lang, 't': text[:700],
                      'd': iso(dt), 'u': 'https://t.me/' + pid, 'img': safe_url(img.group(1)) if img else None,
                      'v': 1 if vid else 0, 'views': views.group(1) if views else None, 'th': tt[:3]})
    return posts


def telegram():
    out, fails = [], []
    def run(ch):
        try:
            return ch, telegram_channel(ch), None
        except Exception as e:
            return ch, [], str(e)[:100]
    with ThreadPoolExecutor(6) as ex:
        for ch, posts, err in ex.map(run, TELEGRAM):
            if err: fails.append(ch[0])
            out += posts
    out.sort(key=lambda r: r['d'], reverse=True)
    status['telegram'] = {'ok': len(TELEGRAM) - len(fails), 'failed': fails, 'n': len(out)}
    return out[:500]


# ------------------------------------------------------------------ Bluesky (journalists, outlets, OSINT)
BLUESKY = [
    # handle, kind
    ('reuters.com', 'Outlet'), ('apnews.com', 'Outlet'), ('afp.com', 'Outlet'), ('nytimes.com', 'Outlet'),
    ('washingtonpost.com', 'Outlet'), ('wsj.com', 'Outlet'), ('bloomberg.com', 'Outlet'), ('theguardian.com', 'Outlet'),
    ('aljazeera.com', 'Outlet'), ('npr.org', 'Outlet'), ('cnn.com', 'Outlet'), ('politico.com', 'Outlet'),
    ('axios.com', 'Outlet'), ('semafor.com', 'Outlet'), ('economist.com', 'Outlet'), ('france24.com', 'Outlet'),
    ('euronews.com', 'Outlet'), ('miamiherald.com', 'Outlet'), ('timesofisrael.com', 'Outlet'), ('theintercept.com', 'Outlet'),
    ('dropsitenews.com', 'Outlet'), ('breakingdefense.com', 'Defense outlet'), ('twz.com', 'Defense outlet'),
    ('bellingcat.com', 'OSINT'), ('eliothiggins.bsky.social', 'OSINT'), ('osinttechnical.bsky.social', 'OSINT'),
    ('auroraintel.bsky.social', 'OSINT'), ('osintradar.bsky.social', 'OSINT'), ('tankertrackers.com', 'Ship tracking'),
    ('danlamothe.bsky.social', 'Journalist'), ('alexhorton.bsky.social', 'Journalist'), ('shaneharris.bsky.social', 'Journalist'),
    ('natashabertrand.bsky.social', 'Journalist'), ('taracopp.bsky.social', 'Journalist'), ('jimsciutto.bsky.social', 'Journalist'),
    ('kenklippenstein.bsky.social', 'Journalist'), ('julianborger.bsky.social', 'Journalist'), ('michaeldweiss.bsky.social', 'Journalist'),
    ('javierblas.bsky.social', 'Journalist'), ('tparsi.bsky.social', 'Analyst'), ('alivaez.bsky.social', 'Analyst'),
    ('ianbremmer.com', 'Analyst'), ('elestornudo.bsky.social', 'Independent Cuban media'),
]
BSKY = 'https://public.api.bsky.app/xrpc/app.bsky.feed.getAuthorFeed?filter=posts_no_replies&limit=30&actor='


def bsky_posts(handle, kind, data):
    out = []
    for f in data.get('feed', []):
        p = f.get('post', {}); r = p.get('record', {})
        if f.get('reason'):  # reposts
            continue
        text = r.get('text', '')
        emb = p.get('embed') or {}
        ext = emb.get('external') or (emb.get('media') or {}).get('external') or {}
        imgs = emb.get('images') or (emb.get('media') or {}).get('images') or []
        full = text + ' ' + (ext.get('title') or '') + ' ' + (ext.get('description') or '')
        try:
            dt = datetime.fromisoformat(r.get('createdAt', '').replace('Z', '+00:00'))
        except Exception:
            continue
        if (NOW - dt).total_seconds() > 48 * 3600 or dt > NOW + timedelta(minutes=10):
            continue
        tt = tag(full)
        if not tt or not CONFLICT.search(full):
            continue
        rk = p.get('uri', '').split('/')[-1]
        a = p.get('author', {})
        out.append({'p': 'bluesky', 'a': a.get('displayName') or handle, 'h': '@' + handle, 'k': kind, 't': text[:700],
                    'd': iso(dt), 'u': 'https://bsky.app/profile/%s/post/%s' % (handle, rk),
                    'x': {'t': clean(ext.get('title'), 160), 'u': safe_url(ext.get('uri'))} if ext.get('uri') else None,
                    'img': safe_url(imgs[0].get('thumb')) if imgs else None, 'th': tt[:3],
                    'likes': p.get('likeCount', 0), 'rp': p.get('repostCount', 0)})
    return out


def bluesky():
    out, fails = [], []
    def run(hk):
        try:
            return hk, json.loads(get(BSKY + hk[0], timeout=20)), None
        except Exception as e:
            return hk, None, str(e)[:100]
    with ThreadPoolExecutor(8) as ex:
        for (h, k), d, err in ex.map(run, BLUESKY):
            if err: fails.append(h); continue
            out += bsky_posts(h, k, d)
    out.sort(key=lambda r: r['d'], reverse=True)
    status['bluesky'] = {'ok': len(BLUESKY) - len(fails), 'failed': fails, 'n': len(out)}
    return out[:400]


# ------------------------------------------------------------------ Mastodon + Lemmy (forums)
MASTO_TAGS = [('mastodon.social', 'Iran'), ('mastodon.social', 'Cuba'), ('mastodon.social', 'Ukraine'),
              ('mastodon.social', 'Sudan'), ('mastodon.social', 'Hormuz'), ('mastodon.social', 'Venezuela'),
              ('mastodon.social', 'Colombia'), ('mastodon.social', 'Pakistan'), ('mastodon.social', 'WestPapua')]


def masto_status(s, src):
    a = s.get('account', {})
    text = clean(s.get('content'))
    try:
        dt = datetime.fromisoformat(s.get('created_at', '').replace('Z', '+00:00'))
    except Exception:
        return None
    if (NOW - dt).total_seconds() > 48 * 3600:
        return None
    media = s.get('media_attachments') or []
    return {'p': 'mastodon', 'a': a.get('display_name') or a.get('username'), 'h': '@' + (a.get('acct') or ''), 'k': src,
            't': text[:700], 'd': iso(dt), 'u': safe_url(s.get('url') or s.get('uri')), 'l': s.get('language'),
            'img': safe_url(media[0].get('preview_url')) if media else None, 'th': tag(text)[:3]}


def forums():
    out, fails = [], []
    jobs = [('tag', inst, t) for inst, t in MASTO_TAGS] + [('journa', 'journa.host', None)]
    lemmy_q = [('Cuba', 'caribbean'), ('Iran', 'mideast'), ('Hormuz', 'mideast'), ('Ukraine', 'ukraine'), ('Sudan', 'africa'),
               ('Congo', 'africa'), ('Colombia', 'colombia'), ('Papua', 'papua'), ('Pakistan', 'afpak'), ('Venezuela', 'caribbean')]
    jobs += [('lemmy', 'lemmy.world', q) for q in lemmy_q]
    def run(j):
        kind, inst, q = j
        try:
            if kind == 'tag':
                return j, json.loads(get('https://%s/api/v1/timelines/tag/%s?limit=30' % (inst, q[0] if isinstance(q, tuple) else q), 20)), None
            if kind == 'journa':
                return j, json.loads(get('https://journa.host/api/v1/timelines/public?local=true&limit=40', 20)), None
            return j, json.loads(get('https://lemmy.world/api/v3/search?type_=Posts&sort=New&limit=25&q=' + urllib.parse.quote(q[0]), 20)), None
        except Exception as e:
            return j, None, str(e)[:100]
    with ThreadPoolExecutor(6) as ex:
        for (kind, inst, q), d, err in ex.map(run, jobs):
            if err: fails.append('%s %s' % (inst, q[0] if isinstance(q, tuple) else (q or ''))); continue
            if kind in ('tag', 'journa'):
                for s in d:
                    r = masto_status(s, 'journa.host (journalists)' if kind == 'journa' else '#' + q)
                    if not r: continue
                    if kind == 'journa' and not (r['th'] and CONFLICT.search(r['t'])): continue
                    if kind == 'tag' and not r['th']: r['th'] = tag('#' + q) or []
                    out.append(r)
            else:
                for p in d.get('posts', []):
                    po, co, cr, ct = p.get('post', {}), p.get('community', {}), p.get('creator', {}), p.get('counts', {})
                    try:
                        dt = datetime.fromisoformat(po.get('published', '').replace('Z', '+00:00'))
                        if dt.tzinfo is None: dt = dt.replace(tzinfo=timezone.utc)
                    except Exception:
                        continue
                    if (NOW - dt).total_seconds() > 72 * 3600: continue
                    text = po.get('name', '') + ' ' + (po.get('body') or '')[:300]
                    tt = tag(text) or [q[1]]
                    out.append({'p': 'lemmy', 'a': cr.get('name'), 'h': 'c/' + (co.get('name') or ''), 'k': 'Forum (' + (co.get('title') or co.get('name') or '') + ')',
                                't': clean(po.get('name'), 300), 'body': clean(po.get('body'), 400), 'd': iso(dt),
                                'u': safe_url(po.get('ap_id')), 'x': {'t': None, 'u': safe_url(po.get('url'))} if po.get('url') else None,
                                'score': ct.get('score'), 'comments': ct.get('comments'), 'th': tt[:3],
                                'img': safe_url(po.get('thumbnail_url'))})
    dedup, seen = [], set()
    for r in sorted(out, key=lambda r: r['d'], reverse=True):
        k = r.get('u') or r['t'][:80]
        if k in seen: continue
        seen.add(k); dedup.append(r)
    status['forums'] = {'ok': len(jobs) - len(fails), 'failed': fails, 'n': len(dedup)}
    return dedup[:400]


# ------------------------------------------------------------------ GDELT 2.0 events, rolling 24 h
CAMEO = {'15': 'Military posture', '18': 'Assault', '19': 'Fighting', '20': 'Mass violence',
         '152': 'Raised military alert', '154': 'Mobilized armed forces', '155': 'Mobilized cyber forces',
         '180': 'Unconventional violence', '181': 'Abduction / hostage-taking', '182': 'Physical assault', '183': 'Bombing',
         '1831': 'Suicide bombing', '1832': 'Vehicle bombing', '1833': 'Roadside bombing', '184': 'Human shield', '185': 'Assassination attempt',
         '186': 'Assassination', '190': 'Conventional military force', '191': 'Blockade / restricted movement', '192': 'Occupied territory',
         '193': 'Small-arms fighting', '194': 'Artillery and tank fire', '195': 'Aerial weapons', '1951': 'Precision-guided aerial munitions',
         '1952': 'Remotely piloted aerial munitions', '196': 'Violated ceasefire', '200': 'Unconventional mass violence', '201': 'Mass expulsion',
         '202': 'Mass killing', '203': 'Ethnic cleansing', '204': 'Weapons of mass destruction'}


def gdelt():
    gdir = os.path.join(CACHE, 'gdelt'); os.makedirs(gdir, exist_ok=True)
    lu = get('https://data.gdeltproject.org/gdeltv2/lastupdate.txt', 20)
    last = re.search(r'/(\d{14})\.export\.CSV\.zip', lu).group(1)
    t = datetime.strptime(last, '%Y%m%d%H%M%S').replace(tzinfo=timezone.utc)
    want = [(t - timedelta(minutes=15 * i)).strftime('%Y%m%d%H%M%S') for i in range(96)]
    have = set(f[:14] for f in os.listdir(gdir))
    fetched, fails = 0, 0
    for stamp in want:
        if stamp in have: continue
        if fetched >= 100: break
        try:
            z = zipfile.ZipFile(io.BytesIO(get('https://data.gdeltproject.org/gdeltv2/%s.export.CSV.zip' % stamp, 30, binary=True)))
            raw = z.read(z.namelist()[0]).decode('utf-8', 'replace')
        except Exception:
            fails += 1
            open(os.path.join(gdir, stamp + '.json'), 'w').write('[]') if fails > 3 else None
            continue
        rows = []
        for c in csv.reader(io.StringIO(raw), delimiter='\t'):
            if len(c) < 61 or c[29] != '4' or c[28] not in ('15', '18', '19', '20') and c[26][:3] != '191':
                if not (len(c) >= 61 and c[28] == '15'):
                    continue
            if c[51] not in ('3', '4') or not c[56] or not c[57]:
                continue  # city-level places only (country centroids pile up and mislead)
            try:
                lat, lon = round(float(c[56]), 3), round(float(c[57]), 3)
            except ValueError:
                continue
            url = safe_url(c[60])
            if not url: continue
            rows.append([lat, lon, c[26], clean(c[52], 80), clean(c[6], 40), clean(c[16], 40), url, c[59], int(c[31] or 1), c[25] == '1'])
        with open(os.path.join(gdir, stamp + '.json'), 'w', encoding='utf-8') as fh:
            json.dump(rows, fh)
        fetched += 1
    keep = set(want)
    events, seen = [], set()
    for f in sorted(os.listdir(gdir), reverse=True):
        if f[:14] not in keep:
            try: os.remove(os.path.join(gdir, f))
            except OSError: pass
            continue
        try:
            rows = json.load(open(os.path.join(gdir, f), encoding='utf-8'))
        except Exception:
            continue
        for r in rows:
            if r[6] in seen: continue  # one event per article
            seen.add(r[6])
            code = r[2]
            label = CAMEO.get(code) or CAMEO.get(code[:3]) or CAMEO.get(code[:2]) or 'Conflict event'
            events.append({'la': r[0], 'lo': r[1], 'c': code, 'e': label, 'pl': r[3], 'a1': r[4], 'a2': r[5], 'u': r[6],
                           'd': datetime.strptime(r[7], '%Y%m%d%H%M%S').strftime('%Y-%m-%dT%H:%M:%SZ'), 'm': r[8], 'th': theater_of(r[0], r[1])})
    # outside the theaters, keep only widely reported fighting (domestic crime is coded as 'fight' too)
    events = [e for e in events if e['th'] or (e['m'] >= 5 and e['c'][:2] in ('19', '20', '15'))]
    events.sort(key=lambda e: (e['m'], e['d']), reverse=True)
    status['gdelt'] = {'ok': 1, 'failed': [], 'n': len(events), 'newFiles': fetched, 'latest': iso(t)}
    return events[:6000]


BOXES = {  # lat_min, lat_max, lon_min, lon_max
    'caribbean': (5, 30, -90, -58), 'mideast': (11, 42, 25, 64), 'ukraine': (43, 60, 22, 62),
    'africa': (-28, 25, -18, 52), 'colombia': (-5, 13.5, -80, -66), 'papua': (-10, 1, 130, 142), 'afpak': (24, 38, 60, 76)}


def theater_of(lat, lon):
    for k, (a, b, c, d) in BOXES.items():
        if a <= lat <= b and c <= lon <= d:
            return k
    return None


# ------------------------------------------------------------------ NASA FIRMS hotspots (VIIRS NOAA-20, last 24 h)
def firms():
    raw = get('https://firms.modaps.eosdis.nasa.gov/data/active_fire/noaa-20-viirs-c2/csv/J1_VIIRS_C2_Global_24h.csv', 90)
    pts = []
    for r in csv.DictReader(io.StringIO(raw)):
        try:
            la, lo, frp = float(r['latitude']), float(r['longitude']), float(r['frp'] or 0)
        except ValueError:
            continue
        th = theater_of(la, lo)
        if not th or r.get('confidence') == 'low': continue
        if th in ('africa', 'caribbean', 'colombia') and frp < 25: continue  # dry-season crop burning would bury everything else
        if frp < 4: continue
        pts.append([round(la, 3), round(lo, 3), round(frp, 1), r['acq_date'] + 'T' + r['acq_time'][:2] + ':' + r['acq_time'][2:] + 'Z', r.get('daynight'), th])
    pts.sort(key=lambda p: -p[2])
    status['firms'] = {'ok': 1, 'failed': [], 'n': len(pts)}
    return pts[:5000]


# ------------------------------------------------------------------ military aircraft (ADS-B, adsb.lol)
def aircraft():
    d = json.loads(get('https://api.adsb.lol/v2/mil', 30))
    out = []
    for a in d.get('ac', []):
        if a.get('lat') is None or a.get('lon') is None: continue
        out.append({'hex': a.get('hex'), 'f': (a.get('flight') or '').strip(), 'r': a.get('r'), 'ty': a.get('t'),
                    'la': round(a['lat'], 4), 'lo': round(a['lon'], 4), 'al': a.get('alt_baro'), 'gs': a.get('gs'),
                    'tr': a.get('track'), 'sq': a.get('squawk'), 'th': theater_of(a['lat'], a['lon'])})
    status['aircraft'] = {'ok': 1, 'failed': [], 'n': len(out)}
    return {'at': iso(NOW), 'ac': out}


# ------------------------------------------------------------------ markets (Yahoo Finance)
MARKETS = [('BZ=F', 'Brent', '$'), ('CL=F', 'WTI', '$'), ('NG=F', 'US nat gas', '$'), ('GC=F', 'Gold', '$'),
           ('^GSPC', 'S&P 500', ''), ('^VIX', 'VIX', ''), ('ITA', 'US defense ETF', '$'), ('RUB=X', 'USD/RUB', ''), ('DX-Y.NYB', 'Dollar index', '')]


def markets():
    out, fails = [], []
    for sym, name, cur in MARKETS:
        try:
            d = json.loads(get('https://query1.finance.yahoo.com/v8/finance/chart/%s?range=1mo&interval=1d' % urllib.parse.quote(sym), 20))
            r = d['chart']['result'][0]; m = r['meta']
            closes = []
            for c in r['indicators']['quote'][0]['close']:
                if c is not None and (not closes or abs(c - closes[-1]) > 1e-9):
                    closes.append(c)  # holidays repeat the last close
            last = m.get('regularMarketPrice') or closes[-1]
            prev = m.get('chartPreviousClose') if len(closes) < 2 else closes[-2]
            if closes and abs(closes[-1] - last) > 1e-4 * abs(last):
                prev = closes[-1]  # a new session is under way: compare with the last full close
            out.append({'s': sym, 'n': name, 'c': cur, 'v': round(last, 2), 'chg': round(100 * (last / prev - 1), 2) if prev else None,
                        'spark': [round(c, 2) for c in closes[-22:]], 'at': iso(datetime.fromtimestamp(m.get('regularMarketTime', 0), timezone.utc))})
        except Exception:
            fails.append(name)
    status['markets'] = {'ok': len(out), 'failed': fails, 'n': len(out)}
    return out


# ------------------------------------------------------------------ DeepStateMap (front line snapshot for offline / Claude copy)
DROP_TERR = re.compile(r'prussia|karel|ichkeria|petsamo|salla|estonia|latvia|pechor|kuril', re.I)


def frontline():
    d = json.loads(get('https://deepstatemap.live/api/history/last', 60))
    keep = []
    for f in d['map']['features']:
        n = f['properties'].get('name', '')
        if DROP_TERR.search(n): continue
        g = f['geometry']
        if g['type'] == 'Polygon':
            g['coordinates'] = [[[round(x, 4), round(y, 4)] for x, y, *_ in ring] for ring in g['coordinates']]
        elif g['type'] == 'Point':
            g['coordinates'] = [round(g['coordinates'][0], 4), round(g['coordinates'][1], 4)]
        p = f['properties']
        keep.append({'type': 'Feature', 'geometry': g, 'properties': {'name': n, 'description': (p.get('description') or '')[:400], 'fill': p.get('fill')}})
    status['frontline'] = {'ok': 1, 'failed': [], 'n': len(keep), 'id': d.get('id')}
    return {'id': d.get('id'), 'fetched': iso(NOW), 'features': keep}


def write_js(name, var, obj):
    tmp = os.path.join(DATA, name + '.tmp')
    with open(tmp, 'w', encoding='utf-8') as fh:
        fh.write('window.%s = ' % var)
        json.dump(obj, fh, ensure_ascii=False, separators=(',', ':'))
        fh.write(';\n')
    os.replace(tmp, os.path.join(DATA, name))


def main():
    os.makedirs(CACHE, exist_ok=True)
    prev = {}
    try:  # keep the last good copy of any source that fails this time
        t = open(os.path.join(DATA, 'live.js'), encoding='utf-8').read()
        prev = json.loads(t[t.index('=') + 1:].rstrip().rstrip(';'))
    except Exception:
        pass
    parts = {'news': news, 'telegram': telegram, 'bluesky': bluesky, 'forums': forums, 'gdelt': gdelt,
             'firms': firms, 'aircraft': aircraft, 'markets': markets}
    live = {'fetched': iso(NOW)}
    with ThreadPoolExecutor(4) as ex:
        futs = {k: ex.submit(f) for k, f in parts.items()}
        for k, fu in futs.items():
            try:
                live[k] = fu.result(timeout=300)
            except Exception as e:
                status[k] = {'ok': 0, 'failed': [str(e)[:140]], 'n': 0, 'stale': True}
                live[k] = prev.get(k, [] if k != 'aircraft' else {'at': None, 'ac': []})
                continue
            # every request of a source failed (e.g. a site that blocks cloud servers): keep the last good copy
            st = status.get(k) or {}
            if st.get('ok', 1) == 0 and prev.get(k):
                live[k] = prev[k]
                st['stale'] = True
    live['status'] = status
    # the page re-uses these to fetch Bluesky / Mastodon / Lemmy live and to tag posts the same way
    live['sources'] = {'bluesky': [[h, k] for h, k in BLUESKY], 'masto': [t for _, t in MASTO_TAGS],
                       'telegram': [[c[0], c[1], c[2]] for c in TELEGRAM], 'rx': THEATERS, 'conflict': CONFLICT.pattern}
    live['at'] = {k: (iso(NOW) if not status.get(k, {}).get('stale') else (prev.get('at') or {}).get(k)) for k in parts}
    write_js('live.js', 'LIVE', live)
    try:
        write_js('frontline.js', 'FRONTLINE', frontline())
    except Exception as e:
        status['frontline'] = {'ok': 0, 'failed': [str(e)[:140]], 'n': 0}
    print(json.dumps({k: {kk: vv for kk, vv in v.items() if kk != 'failed'} | {'failed': len(v.get('failed', []))} for k, v in status.items()}))


if __name__ == '__main__':
    main()
