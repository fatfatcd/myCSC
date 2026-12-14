"""WSGI entry point for Nacos default auth + PostgreSQL deployments."""

import base64
import json
import os

import jwt
import psycopg
from werkzeug.exceptions import BadRequest, RequestEntityTooLarge
from werkzeug.wrappers import Request, Response

from .login import application as login
from .discovery import discover
from .history import handle_history
from .instance import InstanceError, handle_instance
from .rules import ModelConflict, add_constraints, add_model, get_model


class AdminRequest(Request):
    max_content_length = 1024 * 1024
    max_form_parts = 1


def application(env, start_response):
    if env['PATH_INFO'] == '/v3/auth/login':
        return login(env, start_response)
    req = Request(env) if env['PATH_INFO'] == '/instance' else AdminRequest(env)

    def reply(status, **payload):
        return Response(json.dumps(payload), status=status, content_type='application/json',
                        headers={'Cache-Control': 'no-store'})(env, start_response)

    history = {'/instance/history': 'GET', '/instance/diff': 'GET', '/instance/rollback': 'POST'}
    routes = {**history, '/instances': 'GET', '/v3/admin/schema/add': 'POST', '/v3/admin/model/add': 'POST',
              '/v3/admin/model/update': 'POST',
              '/v3/admin/model/delete': 'POST', '/v3/admin/schema/delete': 'POST',
              '/v3/admin/model/get': 'GET', '/v3/admin/schema/get': 'GET',
              '/v3/admin/model/list': 'GET', '/v3/admin/schema/list': 'GET'}
    if req.path == '/instance':
        methods = ('GET', 'POST', 'PUT', 'DELETE')
    elif req.path in routes:
        methods = (routes[req.path],)
    else:
        return reply(404, code='NOT_FOUND', message='Unknown endpoint')
    if req.method not in methods:
        return reply(405, code='METHOD_NOT_ALLOWED', message='Wrong method')
    auth = req.headers.get('Authorization', '').split()
    if len(auth) != 2 or auth[0].lower() != 'bearer':
        return reply(401, code='UNAUTHENTICATED', message='Bearer token required')
    try:
        key = base64.b64decode(os.environ['CSC_NACOS_TOKEN_SECRET'], validate=True)
        if len(key) < 32:
            raise ValueError('invalid key length')
        alg = 'HS256' if len(key) < 48 else 'HS384' if len(key) < 64 else 'HS512'
        actor = jwt.decode(auth[1], key, algorithms=[alg], options={'require': ['exp', 'sub']})['sub']
        if not isinstance(actor, str) or not actor.strip():
            raise jwt.InvalidTokenError()
    except (jwt.InvalidTokenError, TypeError, OverflowError):
        return reply(401, code='UNAUTHENTICATED', message='Invalid or expired token')
    except (KeyError, ValueError):
        return reply(503, code='UNAVAILABLE', message='Authentication unavailable')
    try:
        with psycopg.connect(os.environ['CSC_PG_DSN'], connect_timeout=5) as conn:
            if req.path in ('/instances', '/instance') or req.path in history:
                if not conn.execute('SELECT 1 FROM users WHERE username=%s AND enabled', (actor,)).fetchone():
                    return reply(403, code='FORBIDDEN', message='Account unavailable')
                if req.path == '/instance':
                    data = handle_instance(req, auth[1])
                    return reply(201 if req.method == 'POST' else 200, data=data)
                if req.path in history:
                    return reply(200, data=handle_history(req, auth[1], actor))
                return reply(200, data=discover(conn, auth[1], req.args))
            allowed = conn.execute('SELECT 1 FROM users u JOIN roles r ON r.username=u.username '
                                   'WHERE u.username=%s AND u.enabled AND r.role=%s',
                                   (actor, 'ROLE_ADMIN')).fetchone()
            if not allowed:
                return reply(403, code='FORBIDDEN', message='Global admin required')
            if req.path.endswith('/delete'):
                return reply(501, code='NOT_SUPPORTED', message='Deleting definitions is not supported')
            if req.method == 'POST':
                if req.args or req.mimetype != 'multipart/form-data' or req.form or list(req.files) != ['file']:
                    raise ValueError('Expected one multipart file')
                text = req.files['file'].read().decode('utf-8')
                create = add_model if '/model/' in req.path else add_constraints
                if req.path.endswith('/update'):
                    tenants = [t.strip() for t in os.getenv('CSC_MANAGED_TENANTS', '').split(',') if t.strip()]
                    data = add_model(conn, text, actor, update=True, tenants=tenants)
                else:
                    data = create(conn, text, actor)
            elif req.path.endswith('/list'):
                if set(req.args) - {'page', 'pageSize'} or any(
                    len(values) != 1 or not values[0].isascii() or not values[0].isdecimal()
                    for _, values in req.args.lists()
                ):
                    raise ValueError('Invalid pagination parameters')
                page = int(req.args.get('page', '1'))
                size = int(req.args.get('pageSize', '50'))
                if page < 1 or not 1 <= size <= 200:
                    raise ValueError('Invalid page or pageSize')
                if '/model/' in req.path:
                    columns = ('category', 'version')
                    query = 'SELECT category,version FROM csc_model ORDER BY category LIMIT %s OFFSET %s'
                else:
                    columns = ('type', 'pattern', 'description')
                    query = 'SELECT type,pattern,description FROM csc_constraint ORDER BY type LIMIT %s OFFSET %s'
                offset = (page - 1) * size
                rows = conn.execute(query, (size + 1, offset)).fetchall() if offset < 2**63 else []
                data = {'items': [dict(zip(columns, row)) for row in rows[:size]],
                        'page': page, 'pageSize': size, 'hasMore': len(rows) > size}
            else:
                name = 'category' if '/model/' in req.path else 'type'
                if set(req.args) != {name} or len(req.args.getlist(name)) != 1 or not req.args[name]:
                    raise ValueError('Expected a single ' + name)
                if name == 'category':
                    data = get_model(conn, req.args[name])
                else:
                    row = conn.execute('SELECT type,pattern,description FROM csc_constraint WHERE type=%s',
                                       (req.args[name],)).fetchone()
                    if row is None:
                        raise KeyError(name)
                    data = dict(zip(('type', 'pattern', 'description'), row))
    except InstanceError as exc:
        return reply(exc.status, code=exc.code, message=str(exc))
    except KeyError as exc:
        if exc.args == ('CSC_PG_DSN',):
            return reply(503, code='UNAVAILABLE', message='Storage unavailable')
        return reply(404, code='NOT_FOUND', message='Definition not found')
    except psycopg.errors.UniqueViolation:
        return reply(409, code='ALREADY_EXISTS', message='Definition already exists')
    except PermissionError:
        return reply(403, code='FORBIDDEN', message='Tenant not managed')
    except ModelConflict as exc:
        return reply(409, code='MODEL_CONFLICT', message=str(exc))
    except RuntimeError:
        return reply(503, code='UNAVAILABLE', message='Configuration update service unavailable')
    except (ValueError, BadRequest, RequestEntityTooLarge, RecursionError):
        return reply(400, code='INVALID_ARGUMENT', message='Invalid request or definition')
    except psycopg.Error:
        return reply(503, code='UNAVAILABLE', message='Storage unavailable')
    return reply(201 if req.path.endswith('/add') else 200, data=data)
