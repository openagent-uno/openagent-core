"""Authenticated HTTP SDK. The host authenticates every request's headers.

No principal, delegation, device lease, or executor is accepted from caller JSON.
A network failure after submission is uncertain; reconcile the same run ID.
"""
from __future__ import annotations
import asyncio
from dataclasses import asdict
from http.client import IncompleteRead
import inspect
import json
from typing import Callable, Mapping, Any
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode, urlsplit
from urllib.request import Request, build_opener, HTTPRedirectHandler
from openagent_core import RunAdmissionPending, RunRequest, RunRecord, RunEvent, RunEventPage, RunFinalAnswer, OperationResumeOptions, OperationSignal


class RunHTTPError(RuntimeError):
    def __init__(self,status: int):
        self.status=status
        super().__init__(f'Run service returned HTTP {status}')


class AcceptanceUncertain(ConnectionError):
    def __init__(self,run_id: str):
        self.run_id=run_id
        super().__init__('Acceptance is uncertain; reconcile this same run ID')


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs): return None


def _record(value):
    if 'origin_run_id' in value:
        from openagent_core.durable_operations import DurableRunRecord
        return DurableRunRecord(**value)
    return RunRecord(**value)


class _HTTPClient:
    def __init__(self,base_url: str,headers: Callable[[], Any],*,path='/api/v1/runs',timeout=10):
        parsed=urlsplit(base_url)
        if parsed.scheme not in {'http','https'} or not parsed.netloc or parsed.username or parsed.password:
            raise ValueError('An explicit HTTP service origin is required')
        self._base=base_url.rstrip('/')+path.rstrip('/')
        self._headers=headers
        self.timeout=timeout

    async def _request(self,method,path='',body=None):
        headers=self._headers()
        if inspect.isawaitable(headers): headers=await headers
        headers={**dict(headers),'Accept':'application/json'}
        data=json.dumps(body,allow_nan=False,separators=(',',':')).encode() if body is not None else None
        if data is not None: headers['Content-Type']='application/json'
        request=Request(self._base+path,data=data,headers=headers,method=method)
        def fetch():
            try:
                with build_opener(_NoRedirect).open(request,timeout=self.timeout) as response:
                    raw=response.read(16*1024*1024+1)
                    if len(raw)>16*1024*1024: raise ValueError('Run response exceeds client limit')
                    return json.loads(raw)
            except HTTPError as error:
                with error:
                    if error.code == 503 and method == "POST" and path == "":
                        header = error.headers.get("Retry-After")
                        try:
                            data = json.loads(error.read(1025))
                        except (ValueError, UnicodeError):
                            data = None
                        delay = data.get("retry_after_seconds") if isinstance(data, dict) else None
                        if (type(delay) is int and 1 <= delay <= 3600 and str(delay) == header
                                and data.get("error") == "run_admission_pending"):
                            raise RunAdmissionPending(delay) from None
                raise RunHTTPError(error.code) from None
        return await asyncio.to_thread(fetch)


class PersonalClient(_HTTPClient):
    """Read the signed-in caller's sessions and document vault."""
    def __init__(self, base_url, headers, *, path="/api/v1/me", timeout=10):
        super().__init__(base_url, headers, path=path, timeout=timeout)

    async def _catalog(self, resource, **fields):
        query = urlencode({key: value for key, value in fields.items() if value is not None})
        return await self._request("GET", "/" + resource + ("?" + query if query else ""))

    async def sessions(self, *, query=None, cursor=None, limit=50):
        return await self._catalog("sessions", q=query, cursor=cursor, limit=limit)

    async def session(self, session_ref, *, cursor=None, limit=50):
        return await self._catalog("sessions", ref=session_ref, cursor=cursor, limit=limit)

    async def memories(self, *, query=None, cursor=None, limit=50, space=None):
        return await self._catalog("memories", q=query, cursor=cursor, limit=limit, space=space)

    async def memory(self, path, *, space=None):
        return await self._catalog("memories", path=path, space=space)


class RunClient(_HTTPClient):
    async def submit(self,request: RunRequest, *, defer_unready: bool = False) -> RunRecord:
        body = asdict(request)
        if defer_unready:
            body['admission_policy'] = 'defer-unready'
        try:
            value=await self._request('POST',body=body)
        except RunHTTPError as exc:
            if exc.status >= 500:
                raise AcceptanceUncertain(request.run_id) from exc
            raise
        except (URLError,TimeoutError,ConnectionError,OSError,json.JSONDecodeError) as exc:
            raise AcceptanceUncertain(request.run_id) from exc
        return _record(value)

    async def get(self,run_id: str) -> RunRecord:
        return _record(await self._request('GET','/'+quote(run_id,safe='')))

    async def events(self,run_id: str,after: int=0) -> tuple[RunEvent,...]:
        return (await self.events_page(run_id,after)).events

    async def events_page(self,run_id: str,after: int=0,*,limit: int=1000) -> RunEventPage:
        RunEventPage.validate(after, limit)
        path='/'+quote(run_id,safe='')+'/events?after='+str(after)
        if limit != 1000:
            path+='&limit='+str(limit)
        result=await self._request('GET',path)
        return RunEventPage(tuple(RunEvent(**event) for event in result['events']),
                            result['cursor'],result['has_more'])

    async def iter_events(self, run_id: str, after: int = 0, *, limit: int = 1000):
        """Page through available events, retaining at most one authorized page."""
        while True:
            page = await self.events_page(run_id, after, limit=limit)
            if page.has_more and (type(page.cursor) is not int or page.cursor <= after):
                raise ValueError("Run event page did not advance its cursor")
            for event in page.events:
                yield event
            if not page.has_more:
                return
            after = page.cursor

    async def final_answer(self,run_id: str) -> RunFinalAnswer:
        return RunFinalAnswer(**await self._request('GET','/'+quote(run_id,safe='')+'/final-answer'))

    async def resume(self, run_id: str, session_id: str, idempotency_key: str) -> RunRecord:
        """Recover the same logical operation. Reconcile using the same key on uncertainty."""
        return await self._resume_request(run_id, {'session_id': session_id, 'idempotency_key': idempotency_key})

    async def resume_options(self, run_id: str, session_id: str) -> OperationResumeOptions:
        return OperationResumeOptions(**await self._request('GET', '/' + quote(run_id, safe='') +
            '/resume?' + urlencode({'session_id': session_id})))

    async def resume_requirements(self, run_id: str, session_id: str, idempotency_key: str, *,
                                  expected_segment_run_id: str, requirements_revision: str) -> RunRecord:
        """Explicitly accept a discovered revision; never create a new operation lifetime."""
        return await self._resume_request(run_id, dict(session_id=session_id, idempotency_key=idempotency_key,
            intent='requirements', expected_segment_run_id=expected_segment_run_id,
            requirements_revision=requirements_revision))

    async def _resume_request(self, run_id, body):
        try:
            result = await self._request('POST', '/' + quote(run_id, safe='') + '/resume',
                                         body)
        except RunHTTPError as exc:
            if exc.status >= 500:
                raise AcceptanceUncertain(run_id) from exc
            raise
        except (URLError, OSError, IncompleteRead, json.JSONDecodeError) as exc:
            raise AcceptanceUncertain(run_id) from exc
        return _record(result)

    async def signal(self, run_id: str, session_id: str, key: str, value) -> OperationSignal:
        """Deliver one declared event. Repeating the same value is safe after an uncertain response."""
        try:
            return OperationSignal(**await self._request(
                'POST', '/' + quote(run_id, safe='') + '/signals/' + quote(key, safe=''),
                {'session_id': session_id, 'value': value}))
        except RunHTTPError as exc:
            if exc.status >= 500:
                raise AcceptanceUncertain(run_id) from exc
            raise
        except (URLError, OSError, IncompleteRead, json.JSONDecodeError) as exc:
            raise AcceptanceUncertain(run_id) from exc

    async def cancel(self,run_id: str, *, session_id: str | None = None) -> RunRecord:
        body = {"session_id": session_id} if session_id is not None else None
        return _record(await self._request('POST','/'+quote(run_id,safe='')+'/cancel',body))

    async def cancel_unadmitted(self,run_id: str,session_id: str) -> RunRecord:
        return _record(await self._request('POST','/'+quote(run_id,safe='')+'/cancel-unadmitted',
                                           {"session_id": session_id}))

    async def children(self,run_id: str) -> tuple[RunRecord,...]:
        result=await self._request('GET','/'+quote(run_id,safe='')+'/children')
        return tuple(_record(row) for row in result['runs'])

    async def wait(self,run_id: str,*,interval: float=.5) -> RunRecord:
        if interval<=0: raise ValueError('Polling interval must be positive')
        while True:
            result=await self.get(run_id)
            if result.terminal: return result
            await asyncio.sleep(interval)


__all__=['PersonalClient','RunClient','RunRequest','RunRecord','RunEvent','RunEventPage','RunFinalAnswer','RunHTTPError','RunAdmissionPending','AcceptanceUncertain','OperationSignal']
