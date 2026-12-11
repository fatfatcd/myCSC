"""Global rule repository. The caller supplies a DB-API connection and authenticated actor."""

import json
import re


def parse_upload(text):
    def unique(pairs):
        result = {}
        for name, value in pairs:
            if name in result:
                raise ValueError(f'duplicate key: {name}')
            result[name] = value
        return result

    result = json.loads(text, object_pairs_hook=unique)
    if not isinstance(result, dict) or not result:
        raise ValueError('expected a non-empty JSON object')
    return result


def add_constraints(conn, text, actor):
    rules = parse_upload(text)
    rows = []
    for name, spec in rules.items():
        if not name.strip() or not isinstance(spec, dict) or set(spec) - {'pattern', 'description'}:
            raise ValueError(f'invalid constraint: {name}')
        pattern, description = spec.get('pattern'), spec.get('description', '')
        if not isinstance(pattern, str) or not isinstance(description, str):
            raise ValueError(f'invalid constraint: {name}')
        try:
            re.compile(pattern)
        except re.error as exc:
            raise ValueError(f'invalid pattern: {name}') from exc
        rows.append((name, pattern, description, actor))
    with conn.transaction(), conn.cursor() as cur:
        cur.executemany('INSERT INTO csc_constraint(type,pattern,description,updated_by) '
                        'VALUES (%s,%s,%s,%s)', rows)
    return {'types': list(rules)}


class ModelConflict(ValueError):
    pass


def add_model(conn, text, actor, *, update=False, tenants=()):
    fields = parse_upload(text)
    category = fields.pop('category', None)
    if not isinstance(category, str) or not all(p.strip() for p in category.split('.')):
        raise ValueError('invalid category')
    parent = category.rpartition('.')[0] or None
    with conn.transaction(), conn.cursor() as cur:
        cur.execute('SELECT pg_advisory_xact_lock(hashtext(%s))', (category.split('.')[0],))
        parent_fields = {}
        if parent:
            cur.execute('SELECT fields FROM csc_model WHERE category=%s FOR SHARE', (parent,))
            row = cur.fetchone()
            if row is None:
                raise ValueError(f'unknown parent: {parent}')
            parent_fields = row[0]
        for name, spec in fields.items():
            if not name.strip() or name == 'configId' or not isinstance(spec, dict) or set(spec) != {'type', 'value'}:
                raise ValueError(f'invalid field: {name}')
            kind, value = spec['type'], spec['value']
            if not isinstance(kind, str) or not isinstance(value, str):
                raise ValueError(f'invalid type or default: {name}')
            if parent and (name not in parent_fields or parent_fields[name]['type'] != kind):
                raise ValueError(f'field does not match parent: {name}')
            cur.execute('SELECT pattern FROM csc_constraint WHERE type=%s', (kind,))
            rule = cur.fetchone()
            if rule is None or re.fullmatch(rule[0], value) is None:
                raise ValueError(f'unknown type or invalid default: {name}')
        if not update:
            cur.execute('INSERT INTO csc_model(category,parent_category,fields,updated_by) '
                        'VALUES (%s,%s,%s::jsonb,%s)', (category, parent, json.dumps(fields), actor))
            return {'category': category, 'version': 1, 'migration': None}
        cur.execute('SELECT fields,version FROM csc_model WHERE category=%s FOR UPDATE', (category,))
        row = cur.fetchone()
        if row is None:
            raise KeyError(category)
        old, version = row
        cur.execute("SELECT 1 FROM csc_model_job WHERE category=%s AND status <> 'SUCCEEDED'", (category,))
        if cur.fetchone():
            raise ModelConflict('Previous configuration update is incomplete')
        if any(fields[k]['type'] != old[k]['type'] for k in old.keys() & fields.keys()):
            raise ValueError('Changing field types is not supported')
        cur.execute('SELECT fields FROM csc_model WHERE parent_category=%s', (category,))
        if any(child.keys() - fields.keys() for child, in cur.fetchall()):
            raise ModelConflict('Removed field is used by a child model')
        structural = fields.keys() != old.keys()
        if structural and (not isinstance(tenants, (list, tuple)) or not tenants or
                           not all(isinstance(t, str) and t.strip() for t in tenants)):
            raise RuntimeError('Managed tenants are not configured')
        version += 1
        cur.execute('UPDATE csc_model SET fields=%s::jsonb,version=%s,updated_by=%s,updated_at=CURRENT_TIMESTAMP '
                    'WHERE category=%s', (json.dumps(fields), version, actor, category))
        task = None
        if structural:
            cur.execute('INSERT INTO csc_model_job(category,version,old_model,new_model,tenants) '
                        'VALUES (%s,%s,%s::jsonb,%s::jsonb,%s::jsonb)',
                        (category, version, json.dumps(dict(old, category=category)),
                         json.dumps(dict(fields, category=category)), json.dumps(list(dict.fromkeys(tenants)))))
            task = {'targetVersion':version, 'status':'PENDING', 'lastError':None}
        return {'category': category, 'version': version, 'migration': task}


def get_model(conn, category):
    with conn.transaction(), conn.cursor() as cur:
        cur.execute('SELECT m.fields,m.version,j.status,j.last_error FROM csc_model m '
                    'LEFT JOIN csc_model_job j USING(category,version) WHERE category=%s', (category,))
        row = cur.fetchone()
    if row is None:
        raise KeyError(category)
    job = {'targetVersion':row[1], 'status':row[2], 'lastError':row[3]} if row[2] else None
    return {'model': {'category': category, **row[0]}, 'version': row[1], 'migration': job}
