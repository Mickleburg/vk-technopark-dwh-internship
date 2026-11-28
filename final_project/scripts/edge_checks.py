"""Пустые сутки и закрытие пропуска в пакетном слое."""
import json
import time

from common import TABLES, dumps, get, query, require, run_key
from verify import (DAG, RESULTS, api, current, ctx_for, export_run, finished,
                    frontier, manual_run, report_matches, save, wait)


def main():
    before = current()
    stages = []
    for start, end, expected in [('2026-01-05', '2026-01-06', '2026-01-04 00:00:00'),
                                  ('2026-01-04', '2026-01-05', '2026-01-06 00:00:00')]:
        run_id = 'empty__' + start + '__' + str(time.time_ns())
        manual_run(run_id, dict(start=start + 'T00:00:00Z', end=end + 'T00:00:00Z'))
        info = wait(lambda: finished(run_id), 'Не завершились пустые сутки')
        ctx = ctx_for(info['run'])
        manifest = json.loads(get(run_key(ctx) + '/marts.json'))
        require(all(manifest['rows'][name] == 0 for name in TABLES), 'В пустых сутках появились строки')
        require(frontier() == expected, 'Граница перескочила пропуск или не закрыла его')
        for name, rows in current().items():
            require(sorted(dumps(r) for r in rows) == sorted(dumps(r) for r in before[name]),
                    'Пустые сутки изменили другие даты')
        report_matches(late=True)
        export_run('empty/' + start, ctx)
        stages.append(dict(run=info, boundary=frontier(), rows=manifest['rows']))
        print('empty/gap success ' + start, flush=True)
    save('empty_and_gap.json', stages)
    save('commits.json', query('SELECT * FROM cinema.commits ORDER BY commit_id'))
    summary = json.loads((RESULTS / 'summary.json').read_text(encoding='utf-8'))
    summary.update(empty_period_safe=True, frontier_gap_safe=True, boundary=frontier())
    save('summary.json', summary)


if __name__ == '__main__':
    main()
