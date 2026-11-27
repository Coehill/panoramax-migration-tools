#!/usr/bin/env python3
"""Plan, summarise or explicitly copy selected Panoramax sequences."""
import argparse
import csv
import json
import subprocess
import time
from collections import defaultdict
from pathlib import Path
from urllib.parse import urljoin, urlsplit
from uuid import UUID

import requests
import scan_cameras as scanner

SOURCE = 'https://panoramax.openstreetmap.fr'
DESTINATION = 'https://panoramax.bikespaceproject.ca'
PLAN = Path('migration_plan.json')
JOURNAL = Path('migration_journal.json')


def atomic_json(path, data):
    tmp = path.with_suffix('.tmp')
    tmp.write_text(json.dumps(data, ensure_ascii=False), encoding='utf-8')
    tmp.replace(path)


def load_candidates():
    ids = [s.strip() for s in Path('migration_ready.txt').read_text().splitlines() if s.strip()]
    if not ids or len(set(ids)) != len(ids) or any(str(UUID(s)) != s for s in ids):
        raise ValueError('Invalid, empty or duplicate migration-ready sequence IDs')
    selected = set(ids)
    images = defaultdict(set)
    targets = set()
    seen = set()
    with open('matching_images.csv', newline='', encoding='utf-8-sig') as f:
        for row in csv.DictReader(f):
            sid, iid = row['sequence_id'], row['image_id']
            if sid not in selected:
                continue
            if str(UUID(iid)) != iid or iid in seen:
                raise ValueError(f'Invalid or duplicate image ID: {iid}')
            seen.add(iid)
            images[sid].add(iid)
            targets.add((scanner.norm(row['make']), scanner.norm(row['model'])))
    if len(targets) != 1 or not all(next(iter(targets))):
        raise ValueError('Expected one known camera manufacturer and model')
    with open('collections.csv', newline='', encoding='utf-8-sig') as f:
        catalogue = list(csv.DictReader(f))
    by_id = {r['id']: r for r in catalogue}
    if len(by_id) != len(catalogue):
        raise ValueError('Duplicate catalogue sequence')
    rows = []
    for sid in ids:
        row = by_id[sid]
        if not images[sid] or len(images[sid]) != int(row['nb_pictures']):
            raise ValueError(f'Candidate count does not match catalogue: {sid}')
        rows.append(row)
    return rows, images, next(iter(targets))


def original_bytes(feature):
    value = (feature.get('properties') or {}).get('original_file:size')
    # Zero, negative, missing or malformed values are not known file sizes.
    if type(value) is int and value > 0:
        return value
    return None


def fetch_group(client, rows, size):
    groups = {r['id']: {} for r in rows}
    single = len(rows) == 1
    url = (f'{SOURCE}/api/collections/{rows[0]["id"]}/items'
           if single else f'{SOURCE}/api/search')
    params = None if single else {'collections': ','.join(groups), 'limit': size}
    seen = set()
    for feature in client.features(url, params):
        sid = feature.get('collection') or (rows[0]['id'] if single else None)
        iid = feature['id']
        if sid not in groups or iid in seen:
            raise ValueError(f'Unexpected collection or duplicate photograph: {sid}/{iid}')
        seen.add(iid)
        groups[sid][iid] = feature
    return groups


def validate(row, features, images, target):
    sid = row['id']
    if set(features) != images[sid]:
        raise ValueError(f'{sid}: live image IDs differ from candidate inventory')
    if any(scanner.classify(scanner.camera(f, sid), target) != 'matching'
           for f in features.values()):
        raise ValueError(f'{sid}: live camera metadata no longer matches')
    sizes = [original_bytes(f) for f in features.values()]
    return {'sequence_id': sid, 'image_ids': sorted(features),
            'images': len(features), 'known_bytes': sum(s for s in sizes if s is not None),
            'missing_sizes': sum(s is None for s in sizes)}


def inspect_group(client, rows, images, target, size):
    try:
        groups = fetch_group(client, rows, size)
    except requests.HTTPError as exc:
        if len(rows) == 1 or exc.response is None or exc.response.status_code not in (400, 414, 422):
            raise
        mid = len(rows) // 2
        yield from inspect_group(client, rows[:mid], images, target, size)
        yield from inspect_group(client, rows[mid:], images, target, size)
        return
    for row in rows:
        sid = row['id']
        features = groups[sid]
        if len(rows) > 1 and set(features) != images[sid]:
            features = fetch_group(client, [row], size)[sid]
        yield validate(row, features, images, target)


def show_totals(records):
    count = sum(r['images'] for r in records)
    known = sum(r['known_bytes'] for r in records)
    missing = sum(r['missing_sizes'] for r in records)
    print(f'\nSequences: {len(records):,}')
    print(f'Photographs: {count:,}')
    print(f'Photographs with known sizes: {count-missing:,}')
    print(f'Photographs with unknown sizes: {missing:,}')
    label = 'Known original-file subtotal (not the full total)' if missing else 'Total original-file size'
    print(f'{label}: {known:,} bytes = {known/10**9:,.3f} GB = {known/2**30:,.3f} GiB')
    if missing and count > missing:
        estimate = known * count / (count - missing)
        print(f'Estimated total assuming equal average file size: {estimate/10**9:,.3f} GB (not exact)')
    return missing


def build_plan(client, rows, images, target, args):
    groups = list(scanner.batches(rows, args.batch_size, args.batch_sequences))
    records = []
    for i, group in enumerate(groups, 1):
        records.extend(inspect_group(client, group, images, target, args.batch_size))
        print(f'Batch {i}/{len(groups)} | {len(records):,}/{len(rows):,} sequences | '
              f'{client.requests:,} requests', flush=True)
    data = {'source': SOURCE, 'destination': DESTINATION, 'camera': list(target), 'sequences': records}
    atomic_json(PLAN, data)
    path = Path('migration_sizes.csv')
    tmp = path.with_suffix('.tmp')
    with tmp.open('w', newline='', encoding='utf-8') as f:
        fields = ['sequence_id', 'images', 'known_bytes', 'known_gb', 'missing_sizes']
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        for r in records:
            writer.writerow({**{k: r[k] for k in fields if k != 'known_gb'},
                             'known_gb': f'{r["known_bytes"]/10**9:.9f}'})
    tmp.replace(path)
    show_totals(records)
    print(f'Saved {PLAN} and {path}. No migration submitted.')


def destination_ids(session, sid):
    url = f'{DESTINATION}/api/collections/{sid}/items'
    first = True
    visited, ids = set(), set()
    while url:
        if urlsplit(url).scheme != 'https' or urlsplit(url).netloc != urlsplit(DESTINATION).netloc:
            raise ValueError('Unexpected destination pagination URL')
        response = session.get(url, timeout=(15, 120))
        if first and response.status_code == 404:
            return None
        response.raise_for_status()
        if urlsplit(response.url).netloc != urlsplit(DESTINATION).netloc or response.url in visited:
            raise ValueError('Unexpected destination response or pagination loop')
        visited.add(response.url)
        data = response.json()
        for feature in data['features']:
            iid = feature['id']
            if feature.get('collection') not in (None, sid) or iid in ids:
                raise ValueError('Unexpected or duplicate destination image')
            ids.add(iid)
        link = next((l for l in data.get('links', []) if l.get('rel') == 'next'), None)
        if link and link.get('method', 'GET').upper() != 'GET':
            raise ValueError('Unsupported destination pagination method')
        url = urljoin(response.url, link['href']) if link else None
        first = False
    return ids


def load_validated_plan(images, target):
    if not PLAN.exists():
        raise ValueError(f'No saved {PLAN}; run with --plan first')
    data = json.loads(PLAN.read_text(encoding='utf-8'))
    if (data['source'], data['destination'], tuple(data['camera'])) != (SOURCE, DESTINATION, target):
        raise ValueError('Plan belongs to a different migration or camera')
    records = data['sequences']
    planned = {r['sequence_id']: r for r in records}
    if len(planned) != len(records) or set(planned) != set(images):
        raise ValueError('Candidate list changed; rebuild the plan')
    for sid, r in planned.items():
        if (set(r['image_ids']) != images[sid] or len(r['image_ids']) != len(images[sid])
                or type(r['images']) is not int or r['images'] != len(images[sid])):
            raise ValueError('Candidate images changed; rebuild the plan')
        if (type(r['known_bytes']) is not int or r['known_bytes'] < 0
                or type(r['missing_sizes']) is not int
                or not 0 <= r['missing_sizes'] <= r['images']
                or (r['known_bytes'] == 0) != (r['missing_sizes'] == r['images'])):
            raise ValueError(f'Invalid saved size information: {sid}')
    return records


def execute(client, rows, images, target, args):
    records = load_validated_plan(images, target)
    planned = {r['sequence_id']: r for r in records}
    missing = show_totals(records)
    if missing and not args.allow_unknown_sizes:
        raise ValueError('Some sizes are unknown; review the report before explicitly allowing them')
    journal = json.loads(JOURNAL.read_text()) if JOURNAL.exists() else {}
    if not isinstance(journal, dict):
        raise ValueError('Invalid migration journal')
    submitted = 0
    with requests.Session() as dest:
        dest.headers.update({'User-Agent': 'Panoramax-Camera-Migration/1.0', 'Accept': 'application/json'})
        for row in rows:
            sid = row['id']
            expected = images[sid]
            # A verified journal entry is skipped on resume; source files are never deleted.
            if journal.get(sid) == 'verified':
                continue
            existing = destination_ids(dest, sid)
            if existing == expected:
                journal[sid] = 'verified'
                atomic_json(JOURNAL, journal)
                print(f'{sid}: already present, IDs verified', flush=True)
                continue
            if existing is not None or sid in journal:
                raise ValueError(f'{sid}: destination incomplete or prior submission uncertain. '
                                 'Check migration-status and resolve manually before resuming.')
            current = next(inspect_group(client, [row], images, target, args.batch_size))
            if current['known_bytes'] != planned[sid]['known_bytes'] or current['missing_sizes'] != planned[sid]['missing_sizes']:
                raise ValueError(f'{sid}: file sizes changed; rebuild the plan')
            cmd = ['panoramax_cli', 'migration', '--from-api-url', SOURCE,
                   '--to-api-url', DESTINATION, '--from-collection', sid, '--wait']
            print(f'Copying {sid}: {len(expected):,} photographs', flush=True)
            # Persist uncertain state before submission, so interruption cannot cause blind retries.
            journal[sid] = 'submitted_or_uncertain'
            atomic_json(JOURNAL, journal)
            subprocess.run(cmd, check=True)
            submitted += 1
            if destination_ids(dest, sid) != expected:
                raise ValueError(f'{sid}: destination IDs not yet verified; check migration-status')
            journal[sid] = 'verified'
            atomic_json(JOURNAL, journal)
            print(f'{sid}: destination photograph IDs verified', flush=True)
            if submitted >= args.limit:
                break
            time.sleep(args.migration_delay)
    print(f'New sequences copied and verified this run: {submitted:,}. Source unchanged.')


def main():
    parser = argparse.ArgumentParser(
        description=__doc__,
        epilog='No mode selected: display help only. Only --execute can submit migrations.'
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--plan', action='store_true',
                      help='Read-only API scan: calculate sizes and save a validated local plan')
    mode.add_argument('--summary', action='store_true',
                      help='Show totals from the saved plan; no network requests or file changes')
    mode.add_argument('--execute', action='store_true',
                      help='Actually copy sequences to BikeSpace; requires --limit')
    parser.add_argument('--batch-size', type=int, default=2000,
                        help='Maximum photographs targeted per planning batch (default: 2000)')
    parser.add_argument('--batch-sequences', type=int, default=50,
                        help='Maximum sequences per planning batch (default: 50)')
    parser.add_argument('--limit', type=int, help='Maximum new sequences to copy in this execution')
    parser.add_argument('--allow-unknown-sizes', action='store_true',
                        help='Execution only: explicitly allow unknown file sizes')
    parser.add_argument('--migration-delay', type=float, default=5,
                        help='Seconds between new transfers (default: 5)')
    args = parser.parse_args()
    if not 1 <= args.batch_size <= 10000 or not 1 <= args.batch_sequences <= 100 or args.migration_delay < 1:
        parser.error('Invalid batch size, sequence count or migration delay')
    if args.execute and (args.limit is None or args.limit < 1):
        parser.error('--execute requires a positive --limit')
    if not args.execute and (args.limit is not None or args.allow_unknown_sizes):
        parser.error('--limit and --allow-unknown-sizes are execution-only options')
    if not (args.plan or args.summary or args.execute):
        parser.print_help()
        return 0
    client = None
    try:
        if args.summary:
            print('MODE: SUMMARY — local files only; no migration')
        elif args.plan:
            print('MODE: PLAN — read-only API requests; no migration')
        else:
            print(f'MODE: EXECUTE — copy up to {args.limit:,} new sequences; source retained')
        rows, images, target = load_candidates()
        print(f'Camera: {target[0]} | {target[1]}')
        print(f'Candidate sequences: {len(rows):,}; candidate photographs: {sum(map(len, images.values())):,}')
        if args.summary:
            records = load_validated_plan(images, target)
            show_totals(records)
            print(f'From saved {PLAN}; not refreshed against the live API. No migration submitted.')
        else:
            client = scanner.Client(0.5)
            if args.execute:
                execute(client, rows, images, target, args)
            else:
                build_plan(client, rows, images, target, args)
    except (OSError, ValueError, KeyError, TypeError, requests.RequestException,
            scanner.StopScan, subprocess.CalledProcessError) as exc:
        print(f'STOPPED: {exc}')
        return 1
    except KeyboardInterrupt:
        if args.execute:
            print('\nStopped by user. Check the journal before resuming a transfer.')
        else:
            print('\nStopped by user. No migration submitted.')
        return 130
    finally:
        if client is not None:
            client.session.close()
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
