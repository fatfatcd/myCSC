"""Run periodically during the operator-controlled upgrade window."""
import argparse
import os

import psycopg

from .model_update import NacosConfigs, update_instances


def run_one(conn, store, *, writes_paused, retry_failed=False):
    if not writes_paused:
        raise ValueError('An externally enforced upgrade window is required')
    with conn.transaction():
        row = conn.execute('SELECT category,version,old_model,new_model,tenants FROM csc_model_job '
                           'WHERE status=%s ORDER BY category,version LIMIT 1 FOR UPDATE SKIP LOCKED',
                           ('FAILED' if retry_failed else 'PENDING',)).fetchone()
        if not row:
            return None
        category, version, old, new, tenants = row
        failure = None
        try:
            for tenant in tenants:
                update_instances(store, tenant, old, new, apply=True, writes_paused=True)
        except Exception as exc:
            failure = f'{type(exc).__name__} updating tenant {tenant}'
        conn.execute('UPDATE csc_model_job SET status=%s,last_error=%s WHERE category=%s AND version=%s',
                     ('FAILED' if failure else 'SUCCEEDED', failure, category, version))
    if failure:
        raise RuntimeError(failure)
    return category, version


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--writes-paused', action='store_true', required=True)
    parser.add_argument('--retry-failed', action='store_true')
    args = parser.parse_args()
    store = NacosConfigs(os.environ['NACOS_BASE_URL'], os.environ['NACOS_ACCESS_TOKEN'])
    with psycopg.connect(os.environ['CSC_PG_DSN'], autocommit=True) as conn:
        while run_one(conn, store, writes_paused=args.writes_paused, retry_failed=args.retry_failed):
            pass
