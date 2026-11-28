"""Независимая проверка маленького fixture обычным Python."""
import json
import re
from collections import Counter, defaultdict
from pathlib import Path

from common import ROOT, utc


def reference(start, end, late=False):
    start, end = utc(start), utc(end)
    folder = Path(ROOT) / 'data/fixture'

    def rows(name, key):
        result = {}
        for line in (folder / (name + '.jsonl')).read_text(encoding='utf-8').splitlines():
            row = json.loads(line)
            if late or utc(row.get('available_at', '2026-01-01T00:00:00Z')) < utc('2026-01-04T00:00:00Z'):
                result[row[key]] = row
        return list(result.values())

    events = [r for r in rows('events', 'event_id') if start <= utc(r['event_time']) < end]
    profiles = defaultdict(list)
    for row in rows('profile_changes', 'change_id'):
        if utc(row['effective_at']) < end:
            profiles[row['user_id']].append(row)
    scd2 = []
    for user, changes in profiles.items():
        states = []
        for change in sorted(changes, key=lambda r: r['effective_at']):
            state = (change['country'], change['subscription_tier'])
            if not states or state != (states[-1]['country'], states[-1]['subscription_tier']):
                states.append(change)
        for i, row in enumerate(states):
            scd2.append(dict(user_id=user, country=row['country'], subscription_tier=row['subscription_tier'],
                valid_from=utc(row['effective_at']),
                valid_to=utc(states[i + 1]['effective_at']) if i + 1 < len(states) else None,
                is_current=i + 1 == len(states)))
    minutes, country, counts, words = defaultdict(lambda: [0, 0]), defaultdict(lambda: [0, 0]), Counter(), Counter()
    for event in events:
        timestamp = utc(event['event_time'])
        day = str(timestamp.date())
        if event['event_type'] == 'search':
            words.update((day, word) for word in re.split(r'\s+', event['query'].lower()) if len(word) > 4)
            continue
        versions = [p for p in scd2 if p['user_id'] == event['user_id'] and p['valid_from'] <= timestamp
                    and (p['valid_to'] is None or timestamp < p['valid_to'])]
        if len(versions) != 1:
            raise ValueError('Oracle: нет ровно одной версии')
        profile = versions[0]
        for target, key in [(minutes, (day, timestamp.replace(second=0, microsecond=0), event['content_id'])),
                            (country, (day, profile['country'], profile['subscription_tier']))]:
            target[key][0] += 1
            target[key][1] += event['watch_time_seconds']
        counts[(day, event['content_id'])] += 1
    result = dict(minutes=[dict(day=k[0], minute=k[1], content_id=k[2], views=v[0], watch_seconds=v[1])
                           for k, v in minutes.items()],
                  country=[dict(day=k[0], country=k[1], subscription_tier=k[2], views=v[0], watch_seconds=v[1])
                           for k, v in country.items()],
                  words=[dict(day=k[0], word=k[1], frequency=v) for k, v in words.items()], top5=[])
    for day in sorted({k[0] for k in counts}):
        ranked = sorted([(k[1], v) for k, v in counts.items() if k[0] == day], key=lambda r: (-r[1], r[0]))[:5]
        result['top5'].extend(dict(day=day, content_id=c, views=n, rank=i + 1) for i, (c, n) in enumerate(ranked))
    return result, scd2
