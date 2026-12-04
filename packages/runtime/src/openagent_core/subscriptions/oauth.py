"""Public token exchange for a host that owns PKCE and encrypted custody.

No browser, callback listener, environment lookup or credential persistence.
Hosts verify state, keep the PKCE verifier private, and authorize each use.
"""
from __future__ import annotations
import importlib
import json
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from .errors import ERROR_BODY_LIMIT, SubscriptionError, upstream_failure


class TokenEndpointError(RuntimeError):
    def __init__(self, status, body=b''):
        self.status = status
        self.body = body[:ERROR_BODY_LIMIT]
        # Native refresh guards recognize invalid_grant, without retaining an
        # upstream description in the exception message or host logs.
        try:
            data = json.loads(self.body)
            code = data.get('error') if isinstance(data, dict) else None
        except ValueError:
            code = None
        super().__init__('invalid_grant' if code == 'invalid_grant' else 'Subscription token endpoint failed')


def post_token(vendor, endpoint, body):
    """Shared bounded token transport for the vendor or an explicit host OAuth client."""
    agent = ('claude-cli/' + importlib.import_module(
        'openagent_core.subscriptions.claude.cc_anthropic').CC_VERSION + ' (external, sdk-cli)'
        if vendor == 'claude' else 'codex_cli_rs/0.149.0')
    headers = {'content-type': 'application/json', 'accept': 'application/json', 'user-agent': agent}
    payload = json.dumps(body).encode()
    try:
        from curl_cffi import requests
    except ImportError:
        import urllib.request
        import urllib.error
        class NoRedirect(urllib.request.HTTPRedirectHandler):
            def redirect_request(self, *args, **kwargs):
                return None
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())
        try:
            response = opener.open(urllib.request.Request(endpoint, data=payload, headers=headers), timeout=20)
        except urllib.error.HTTPError as error:
            raise TokenEndpointError(error.code, error.read(ERROR_BODY_LIMIT)) from None
        with response:
            status, content = response.status, response.read(ERROR_BODY_LIMIT + 1)
    else:
        with requests.Session(impersonate='chrome', trust_env=False) as session:
            response = session.post(endpoint, data=payload, headers=headers, timeout=20, allow_redirects=False)
            status, content = response.status_code, response.content
    if status != 200 or len(content) > ERROR_BODY_LIMIT:
        raise TokenEndpointError(status, content)
    try:
        data = json.loads(content)
    except ValueError:
        raise TokenEndpointError(502) from None
    if not isinstance(data, dict) or not isinstance(data.get('access_token'), str) or not data['access_token']:
        raise TokenEndpointError(502)
    return data


def begin_oauth(provider, *, client_id=None, authorize_url=None, redirect_uri=None, scopes=None):
    """Make a PKCE request for a host that will authorize and consume the state."""
    if provider not in {'claude', 'codex'}:
        raise ValueError('Unknown subscription provider')
    auth = importlib.import_module(f'openagent_core.subscriptions.{provider}.auth')
    login = auth.begin_login()
    native = urlsplit(login.authorize_url)
    params = dict(parse_qsl(native.query))
    params.update({key: value for key, value in (
        ('client_id', client_id), ('redirect_uri', redirect_uri), ('scope', scopes),
    ) if value})
    endpoint = _https_endpoint(authorize_url) if authorize_url else native
    return {
        'state': login.state,
        'verifier': login.verifier,
        'authorize_url': urlunsplit(endpoint._replace(query=urlencode(params))),
        'redirect_uri': params['redirect_uri'],
    }


def _https_endpoint(endpoint):
    target = urlsplit(endpoint)
    if (target.scheme != 'https' or not target.hostname or target.username is not None
            or target.password is not None or target.query or target.fragment):
        raise ValueError('An HTTPS OAuth endpoint without credentials, query or fragment is required')
    return target


async def oauth(provider, operation, fields, *, redirect_uri=None, refresh_scope=None,
                client_id=None, token_endpoint=None):
    """Exchange or refresh through the same protocol used by native accounts.

    Explicit redirect/scope must match the host's issued authorization request.
    Return credential material only to the trusted host; never expose it in a
    public UI response. This operation does not read or write any store.
    """
    if provider not in {'claude', 'codex'} or not isinstance(fields, dict):
        raise ValueError('Invalid subscription provider or fields')
    expected = {'code', 'state', 'verifier'} if operation == 'exchange' else {'refresh_token'}
    if operation not in {'exchange', 'refresh'} or set(fields) != expected or any(
        not isinstance(value, str) or not value or len(value) > 8192 for value in fields.values()
    ):
        raise ValueError('Invalid subscription OAuth operation or fields')
    auth = importlib.import_module(f'openagent_core.subscriptions.{provider}.auth')
    from openagent_core.persistence import run_sync
    options = {}
    if token_endpoint is not None:
        _https_endpoint(token_endpoint)
        options['token_endpoint'] = token_endpoint
    if client_id is not None:
        options['client_id'] = client_id

    def perform():
        if operation == 'refresh':
            scope = {'scope': refresh_scope} if refresh_scope is not None else {}
            return auth.refresh_token(fields['refresh_token'], **options, **scope)
        redirect = {'redirect_uri': redirect_uri} if redirect_uri is not None else {}
        if provider == 'claude':
            return auth.exchange_code(fields['code'], fields['verifier'], fields['state'], **options, **redirect)
        return auth.exchange_code(fields['code'], fields['verifier'], **options, **redirect)
    try:
        result = await run_sync(perform)
        if provider == 'codex' and operation == 'exchange' and not result.get('account_id'):
            raise SubscriptionError()
        return result
    except SubscriptionError:
        raise
    except TokenEndpointError as error:
        failure = upstream_failure(provider, error.status, error.body)
        if error.status in {400, 401}:
            raise SubscriptionError(400, 'subscription_code_rejected' if operation == 'exchange'
                                    else 'subscription_refresh_rejected') from None
        raise failure from None
    except Exception as error:
        if isinstance(error.__cause__, TokenEndpointError) and error.__cause__.status in {400, 401}:
            raise SubscriptionError(400, 'subscription_refresh_rejected') from None
        raise SubscriptionError() from None
