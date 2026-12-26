// Build the WicketX news feed as a static file.
// Fetches BBC Sport cricket RSS and writes news.json in the shape the site expects:
//   { ok: true, generatedAt, items: [{ id, title, excerpt, url, publishedAt, source }] }
// No dependencies: the RSS is small and the shapes are fixed.
import { writeFile } from 'node:fs/promises';

const FEEDS = [
  { url: 'https://feeds.bbci.co.uk/sport/cricket/rss.xml', source: 'BBC Sport' },
];
const OUT = new URL('../news.json', import.meta.url);
const MAX_ITEMS = 20;

function decode(s) {
  return String(s || '')
    .replace(/<!\[CDATA\[([\s\S]*?)\]\]>/g, '$1')
    .replace(/&lt;/g, '<').replace(/&gt;/g, '>')
    .replace(/&quot;/g, '"').replace(/&#0?39;/g, "'").replace(/&apos;/g, "'")
    .replace(/&amp;/g, '&')
    .replace(/<[^>]+>/g, '')
    .replace(/\s+/g, ' ')
    .trim();
}

function pick(block, tag) {
  const m = block.match(new RegExp(`<${tag}[^>]*>([\\s\\S]*?)</${tag}>`, 'i'));
  return m ? decode(m[1]) : '';
}

function itemsFrom(xml, source) {
  const out = [];
  const blocks = xml.match(/<item[\s\S]*?<\/item>/gi) || [];
  for (const b of blocks) {
    const title = pick(b, 'title');
    const link = pick(b, 'link') || pick(b, 'guid');
    const description = pick(b, 'description');
    const pub = pick(b, 'pubDate');
    if (!title || !link) continue;
    let url;
    try { url = new URL(link); } catch { continue; }
    if (url.protocol !== 'https:') continue;
    // the site only renders BBC sport pages; iPlayer and Sounds links are noise
    if (!url.pathname.startsWith('/sport/')) continue;
    const published = pub ? new Date(pub) : null;
    out.push({
      id: url.href,
      title,
      excerpt: description.slice(0, 240),
      url: url.href,
      publishedAt: published && !Number.isNaN(published.getTime()) ? published.toISOString() : null,
      source,
    });
  }
  return out;
}

const seen = new Set();
const items = [];
for (const feed of FEEDS) {
  try {
    const r = await fetch(feed.url, {
      headers: { 'user-agent': 'WicketX-news/1.0 (+https://wicketx.onrender.com)', accept: 'application/rss+xml, application/xml, text/xml' },
      signal: AbortSignal.timeout(30000),
    });
    if (!r.ok) throw new Error(`HTTP ${r.status}`);
    const xml = await r.text();
    for (const it of itemsFrom(xml, feed.source)) {
      if (seen.has(it.id)) continue;
      seen.add(it.id);
      items.push(it);
    }
  } catch (e) {
    console.error(`feed failed ${feed.url}: ${e.message}`);
  }
}

if (!items.length) {
  console.error('no items from any feed; leaving news.json untouched');
  process.exit(1);
}

items.sort((a, b) => String(b.publishedAt || '').localeCompare(String(a.publishedAt || '')));
const payload = { ok: true, generatedAt: new Date().toISOString(), items: items.slice(0, MAX_ITEMS) };
await writeFile(OUT, JSON.stringify(payload, null, 1) + '\n', 'utf8');
console.log(`wrote ${payload.items.length} items to news.json`);
