#!/usr/bin/env python3
"""Read-only Panoramax camera inventory (public metadata)."""
import argparse
import csv
import json
import time
from collections import Counter
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from urllib.parse import urljoin, urlsplit
from uuid import UUID

import requests

API = 'https://panoramax.openstreetmap.fr/api'
CACHE = Path('camera_cache')
CATALOGUE = Path('collections.csv')

class StopScan(Exception):
    pass


def norm(value):
    return str(value or '').strip().casefold()


def camera(feature, sid):
    p = feature.get('properties') or {}
    exif = p.get('exif') or {}
    orientation = p.get('pers:interior_orientation') or {}
    def choose(a, b):
        a, b = str(a or '').strip(), str(b or '').strip()
        return a or b, bool(a and b and norm(a) != norm(b))
    make, mc = choose(exif.get('Exif.Image.Make'), orientation.get('camera_manufacturer'))
    model, dc = choose(exif.get('Exif.Image.Model'), orientation.get('camera_model'))
    return dict(image_id=feature['id'], sequence_id=sid, make=make,
                model=model, conflict=mc or dc)


def classify(p, target):
    if p.get('conflict'):
        return 'conflict'
    if not norm(p['make']) or not norm(p['model']):
        return 'unknown'
    return 'matching' if (norm(p['make']), norm(p['model'])) == target else 'other'


def atomic_json(path, data):
    tmp = path.with_suffix('.tmp')
    tmp.write_text(json.dumps(data, ensure_ascii=False), encoding='utf-8')
    tmp.replace(path)


def read_cache(row):
    path = CACHE / (row['id'] + '.json')
    try:
        data = json.loads(path.read_text(encoding='utf-8'))
        legacy = isinstance(data, list)
        pictures = data if legacy else data['pictures']
        if not isinstance(pictures, list):
            raise ValueError('Invalid cache')
        ids = set()
        for p in pictures:
            if (p['sequence_id'] != row['id'] or not p['image_id']
                or p['image_id'] in ids or not isinstance(p['make'], str)
                or not isinstance(p['model'], str)
                or (not legacy and not isinstance(p.get('conflict'), bool))):
                raise ValueError('Invalid cached picture')
            ids.add(p['image_id'])
        fresh = (not legacy and data.get('version') == 3
                 and data.get('updated') == row.get('updated'))
        return pictures, fresh
    except FileNotFoundError:
        return None, False
    except (OSError, ValueError, KeyError, TypeError) as exc:
        print(f"Invalid cache {row['id']}: {exc}", flush=True)
        return None, False


def save(row, pictures):
    atomic_json(CACHE / (row['id'] + '.json'), {
        'version': 3, 'updated': row.get('updated'), 'pictures': pictures})


def expected(row):
    return int(row['nb_pictures'])


def batches(rows, size, max_sequences):
    group, total = [], 0
    for row in rows:
        n = expected(row)
        if group and (total + n > size or len(group) >= max_sequences):
            yield group
            group, total = [], 0
        group.append(row)
        total += n
    if group:
        yield group


class Client:
    def __init__(self, delay):
        self.delay = delay
        self.last = 0.0
        self.requests = 0
        self.session = requests.Session()
        self.session.headers.update({'Accept': 'application/json',
                                     'User-Agent': 'Panoramax-Camera-Inventory/4.0'})

    def get(self, url, params=None):
        if (urlsplit(url).scheme, urlsplit(url).netloc) != ('https', urlsplit(API).netloc):
            raise ValueError('Unexpected API URL')
        for attempt in range(5):
            time.sleep(max(0, self.delay - (time.monotonic() - self.last)))
            self.last = time.monotonic()
            self.requests += 1
            try:
                r = self.session.get(url, params=params, timeout=(15, 120))
            except (requests.ConnectionError, requests.Timeout) as exc:
                if attempt == 4:
                    raise StopScan(str(exc)) from exc
                time.sleep(5 * 2 ** attempt)
                continue
            if r.status_code in (401, 403):
                raise StopScan(f'Access denied: HTTP {r.status_code}')
            if r.status_code in (429, 500, 502, 503, 504):
                if attempt == 4:
                    raise StopScan(f'Repeated HTTP {r.status_code}')
                wait = 5 * 2 ** attempt
                value = r.headers.get('Retry-After', '')
                try:
                    wait = max(wait, int(value))
                except ValueError:
                    if value:
                        try:
                            dt = parsedate_to_datetime(value)
                            if dt.tzinfo is None:
                                dt = dt.replace(tzinfo=timezone.utc)
                            wait = max(wait, (dt - datetime.now(timezone.utc)).total_seconds())
                        except (TypeError, ValueError, OverflowError):
                            pass
                print(f'HTTP {r.status_code}; waiting {wait:.0f}s', flush=True)
                time.sleep(wait)
                continue
            r.raise_for_status()
            return r.json(), r.url
        raise StopScan('Request retries exhausted')

    def features(self, url, params=None):
        seen = set()
        while url:
            data, actual = self.get(url, params)
            if actual in seen:
                raise ValueError('Pagination loop')
            seen.add(actual)
            if not isinstance(data.get('features'), list):
                raise ValueError('Invalid feature collection')
            yield from data['features']
            link = next((l for l in data.get('links', []) if l.get('rel') == 'next'), None)
            if not link:
                break
            if link.get('method', 'GET').upper() != 'GET':
                raise ValueError('Unsupported pagination method')
            url, params = urljoin(actual, link['href']), None

    def collect(self, rows, size, single=False):
        groups = {r['id']: {} for r in rows}
        if single:
            sid = rows[0]['id']
            url = f'{API}/collections/{sid}/items'
            params = None  # Request all items; follow next links if present.
        else:
            url = f'{API}/search'
            params = {'collections': ','.join(groups), 'limit': size}
        seen = {}
        for f in self.features(url, params):
            sid = f.get('collection') or (rows[0]['id'] if single else None)
            if sid not in groups:
                raise ValueError(f'Unexpected sequence: {sid}')
            p = camera(f, sid)
            iid = p['image_id']
            if not iid:
                raise ValueError('Missing image ID')
            if iid in seen and seen[iid] != p:
                raise ValueError(f'Conflicting duplicate image: {iid}')
            seen[iid] = p
            groups[sid][iid] = p
        return {sid: list(items.values()) for sid, items in groups.items()}


def warn(message):
    print(f'WARNING: {message}', flush=True)
    with open('scan_errors.log', 'a', encoding='utf-8') as f:
        f.write(message + '\n')


def scan_group(client, rows, size):
    # A failed or incomplete batch must not be treated as complete.
    if len(rows) == 1:
        row = rows[0]
        sid = row['id']
        try:
            pictures = client.collect(rows, size, single=True)[sid]
        except StopScan:
            raise
        except (requests.RequestException, ValueError, KeyError, TypeError) as exc:
            warn(f'{sid}: {exc}')
            return
        if len(pictures) != expected(row):
            warn(f'{sid}: expected {expected(row)}, retrieved {len(pictures)}')
        save(row, pictures)
        return
    try:
        result = client.collect(rows, size)
    except StopScan:
        raise
    except (requests.RequestException, ValueError, KeyError, TypeError) as exc:
        warn(f'Batch rejected: {exc}; splitting batch')
        mid = len(rows) // 2
        scan_group(client, rows[:mid], size)
        scan_group(client, rows[mid:], size)
        return
    for row in rows:
        pictures = result[row['id']]
        if len(pictures) == expected(row):
            save(row, pictures)
        else:
            # Preserve any previous cache until the direct request succeeds.
            scan_group(client, [row], size)


def write_csv(name, fields, rows):
    path = Path(name)
    tmp = path.with_suffix('.tmp')
    with tmp.open('w', newline='', encoding='utf-8') as f:
        writer = csv.writer(f)
        writer.writerow(fields)
        writer.writerows(rows)
    tmp.replace(path)


def reports(rows, target):
    inventory = Counter()
    matches, unknown, conflicts, summaries, incomplete = [], [], [], [], []
    unscanned, review, mixed, ready, stale = [], [], [], [], []
    retrieved = ready_photos = 0
    for row in rows:
        sid, n = row['id'], expected(row)
        pictures, fresh = read_cache(row)
        if pictures is None:
            unscanned.append((sid, n))
            continue
        actual = len(pictures)
        retrieved += actual
        counts = Counter()
        for p in pictures:
            state = classify(p, target)
            counts[state] += 1
            inventory[(p['make'], p['model'], state)] += 1
            record = (p['image_id'], sid, p['make'], p['model'])
            if state == 'matching': matches.append(record)
            if state == 'unknown': unknown.append(record)
            if state == 'conflict': conflicts.append(record)
        m, o, u, c = (counts[k] for k in ('matching', 'other', 'unknown', 'conflict'))
        summary = (sid, n, actual, m, o, u, c, actual == n, fresh)
        summaries.append(summary)
        if not fresh: stale.append(summary)
        if actual != n: incomplete.append((sid, n, actual, n - actual))
        if m and o: mixed.append(summary)
        if fresh and actual == n and actual > 0 and m == actual:
            ready.append(sid)
            ready_photos += actual
        elif m or u or c or not fresh or actual != n:
            review.append(summary)
    fields = ['image_id', 'sequence_id', 'make', 'model']
    sf = ['sequence_id', 'expected', 'total', 'matching', 'other', 'unknown',
          'conflict', 'complete', 'cache_current']
    write_csv('camera_inventory.csv', ['make', 'model', 'count', 'classification'],
              [(a,b,n,s) for (a,b,s),n in inventory.most_common()])
    for name, records in [('matching_images.csv', matches), ('unknown_camera.csv', unknown),
                          ('conflicting_camera.csv', conflicts)]:
        write_csv(name, fields, records)
    for name, records in [('sequence_summary.csv', summaries), ('mixed_sequences.csv', mixed),
                          ('review_required.csv', review), ('stale_cache.csv', stale)]:
        write_csv(name, sf, records)
    write_csv('incomplete_sequences.csv', ['sequence_id','expected','retrieved','difference'], incomplete)
    write_csv('unscanned_sequences.csv', ['sequence_id','expected'], unscanned)
    tmp = Path('migration_ready.tmp')
    tmp.write_text(''.join(s + '\n' for s in ready), encoding='utf-8')
    tmp.replace('migration_ready.txt')
    print(f'\nSequences inventoried: {len(summaries):,}/{len(rows):,}')
    print(f'Photographs retrieved: {retrieved:,}/{sum(map(expected, rows)):,}')
    print(f'Matching photographs (including old cache): {len(matches):,}')
    print(f'Unknown camera: {len(unknown):,}; conflicting metadata: {len(conflicts):,}')
    print(f'Unscanned: {len(unscanned):,}; incomplete: {len(incomplete):,}; old cache: {len(stale):,}')
    print(f'Migration candidates: {len(ready):,} sequences / {ready_photos:,} photographs')
    return not (unscanned or incomplete or stale)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--make', required=True)
    parser.add_argument('--model', required=True)
    parser.add_argument('--batch-size', type=int, default=1000)
    parser.add_argument('--batch-sequences', type=int, default=30)
    parser.add_argument('--delay', type=float, default=0.5)
    parser.add_argument('--limit', type=int)
    parser.add_argument('--retry-incomplete', action='store_true')
    parser.add_argument('--report-only', action='store_true')
    parser.add_argument('--refresh', action='store_true')
    args = parser.parse_args()
    target = norm(args.make), norm(args.model)
    if not all(target) or not 1 <= args.batch_size <= 10000 or not 1 <= args.batch_sequences <= 100 or args.delay < 0.25 or (args.limit is not None and args.limit < 1):
        parser.error('Invalid camera, batch size, sequence limit or delay (minimum 0.25s)')
    CACHE.mkdir(exist_ok=True)
    with CATALOGUE.open(newline='', encoding='utf-8-sig') as f:
        rows = list(csv.DictReader(f))
    ids = set()
    pending = []
    for row in rows:
        sid = row['id']
        if str(UUID(sid)) != sid or sid in ids or expected(row) < 0:
            raise ValueError(f'Invalid or duplicate sequence: {sid}')
        ids.add(sid)
        pictures, fresh = read_cache(row)
        if args.refresh or not fresh or (args.retry_incomplete and len(pictures) != expected(row)):
            pending.append(row)
    if args.limit is not None: pending = pending[:args.limit]
    if args.report_only:
        reports(rows, target)
        return 0
    # An explicitly refreshed cache must not remain migration-ready if
    # its new request fails or the scan is interrupted. Keep its pictures.
    if args.refresh:
        for row in pending:
            pictures, fresh = read_cache(row)
            if fresh:
                atomic_json(CACHE / (row['id'] + '.json'), {
                    'version': 0, 'updated': row.get('updated'),
                    'pictures': pictures})
    groups = list(batches(pending, args.batch_size, args.batch_sequences))
    print(f'{len(rows):,} sequences; {len(pending):,} to scan in {len(groups):,} batches')
    client = Client(args.delay)
    start = time.monotonic()
    processed = 0
    code = 0
    try:
        for i, group in enumerate(groups, 1):
            scan_group(client, group, args.batch_size)
            processed += len(group)
            elapsed = time.monotonic() - start
            eta = elapsed * (len(pending) - processed) / processed
            print(f'Batch {i}/{len(groups)} | {processed:,}/{len(pending):,} attempted | '
                  f'{client.requests:,} requests | elapsed {elapsed/60:.1f} min | ETA {eta/60:.1f} min', flush=True)
    except KeyboardInterrupt:
        print('\nInterrupted; completed sequences cached.')
        code = 130
    except StopScan as exc:
        warn(f'Scan stopped: {exc}')
        code = 1
    finally:
        client.session.close()
        complete = reports(rows, target)
        print(f'API requests: {client.requests:,}')
    return code or (0 if complete or args.limit is not None else 1)


if __name__ == '__main__':
    raise SystemExit(main())
