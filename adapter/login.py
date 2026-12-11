"""WSGI login endpoint. Set NACOS_BASE_URL to the trusted upstream context."""

import http.client
import json
import os
from http import HTTPStatus
from urllib.parse import parse_qs, urlencode, urlsplit


def application(env, start_response):
    def reply(status, payload):
        body = json.dumps(payload).encode()
        start_response(f'{status} {HTTPStatus(status).phrase}', [
            ('Content-Type', 'application/json'), ('Cache-Control', 'no-store'),
            ('Content-Length', str(len(body)))])
        return [body]

    def error(status, code):
        return reply(status, {'code': code, 'message': HTTPStatus(status).phrase})

    if env['PATH_INFO'] != '/v3/auth/login':
        return error(404, 'NOT_FOUND')
    if env['REQUEST_METHOD'] != 'POST':
        return error(405, 'METHOD_NOT_ALLOWED')
    if env.get('QUERY_STRING') or env.get('CONTENT_TYPE', '').split(';')[0].strip().lower() != 'application/x-www-form-urlencoded':
        return error(400, 'INVALID_ARGUMENT')
    try:
        size = int(env.get('CONTENT_LENGTH') or 0)
        if not 0 < size <= 16384:
            raise ValueError()
        form = parse_qs(env['wsgi.input'].read(size).decode(), strict_parsing=True,
                        keep_blank_values=True, errors='strict', max_num_fields=2)
        if set(form) != {'username', 'password'} or not all(v[0] for v in form.values()):
            raise ValueError()
    except (ValueError, OSError):
        return error(400, 'INVALID_ARGUMENT')

    conn = None
    try:
        url = urlsplit(os.environ.get('NACOS_BASE_URL', ''))
        if not url.hostname or url.username is not None or url.query or url.fragment:
            raise ValueError()
        if url.scheme == 'https':
            transport = http.client.HTTPSConnection
        elif url.scheme == 'http' and url.hostname in ('127.0.0.1', '::1'):
            transport = http.client.HTTPConnection
        else:
            raise ValueError()
        conn = transport(url.hostname, url.port, timeout=5)
        conn.request('POST', url.path.rstrip('/') + '/v3/auth/user/login',
                     urlencode(form, doseq=True), {'Content-Type': 'application/x-www-form-urlencoded'})
        res = conn.getresponse()
        if res.status in (401, 403):
            return error(401, 'UNAUTHENTICATED')
        if res.status != 200:
            return error(503, 'UNAVAILABLE')
        raw = res.read(65537)
        if len(raw) > 65536:
            raise ValueError()
        data = json.loads(raw)
        if not isinstance(data, dict):
            raise ValueError()
        token, ttl = data.get('accessToken'), data.get('tokenTtl')
        if not isinstance(token, str) or not token.strip() or type(ttl) is not int or ttl <= 0:
            raise ValueError()
        return reply(200, {'data': {'accessToken': token, 'tokenTtl': ttl}})
    except (OSError, http.client.HTTPException, ValueError, RecursionError):
        return error(503, 'UNAVAILABLE')
    finally:
        if conn is not None:
            conn.close()
