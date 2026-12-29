"""Auto's normal dispatcher, SDK and SQLite route a refused primary to backup."""
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from openagent_core.engine import MemoryDB, ModelDispatcher
from openagent_core.models.providers.fallback import FallbackConfig, reset_breaker


@pytest.mark.asyncio
@pytest.mark.parametrize("disabled_backup", [False, True])
async def test_automatic_text_recovers_with_actual_account_label_and_usage(tmp_path, monkeypatch, disabled_backup):
    seen=[]
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args):pass
        def do_POST(self):
            payload=json.loads(self.rfile.read(int(self.headers['Content-Length'])))
            authorization=self.headers.get('Authorization')
            seen.append(authorization)
            limited=authorization=='Bearer limited'
            value=({'error':{'type':'rate_limit_error','message':'quota exhausted'}} if limited else
                   {'id':'fixture','object':'chat.completion','created':1,'model':'fixture-text',
                    'choices':[{'index':0,'message':{'role':'assistant','content':'4503'},'finish_reason':'stop'}],
                    'usage':{'prompt_tokens':100,'completion_tokens':5,'total_tokens':105}})
            data=json.dumps(value).encode();self.send_response(429 if limited else 200)
            self.send_header('Content-Type','application/json');self.send_header('Content-Length',str(len(data)))
            self.end_headers();self.wfile.write(data)
    reset_breaker();server=ThreadingHTTPServer(('127.0.0.1',0),Handler)
    thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    db=MemoryDB(str(tmp_path/'state.sqlite'));await db.connect()
    dispatcher=None
    try:
        for index,(name,key) in enumerate([('primary','limited'),('backup','healthy')]):
            pid=await db.upsert_provider(name=name,framework='api-based',api_key=key,
                base_url=f'http://127.0.0.1:{server.server_port}/v1')
            await db.upsert_model(provider_id=pid,model='fixture-text',is_classifier=index==0)
        if disabled_backup:
            pid = await db.upsert_provider(name="openai", framework="api-based", api_key="disabled",
                                           base_url=f"http://127.0.0.1:{server.server_port}/v1")
            await db.upsert_model(provider_id=pid, model="fixture-text", enabled=False)
            # Keep even a regression hermetic. A built-in fallback must never
            # attempt to create a fresh connection from process credentials.
            monkeypatch.setattr("openagent_core.models.providers.utils._get_model_class",
                                lambda *_: pytest.fail("disabled backup reached the standalone factory"))
        dispatcher=ModelDispatcher(providers_config=await db.materialise_providers_config(enabled_only=True))
        dispatcher.set_db(db)
        if disabled_backup:
            attempts = []
            dispatcher.set_fallback_config(FallbackConfig(
                on_rate_limit=["openai:fixture-text"],
                callback=lambda primary, backup, err: attempts.append((primary, backup)),
            ))
        result=await dispatcher.generate([{'role':'user','content':'237 × 19'}],session_id='fixture-auto')
        assert '4503' in result.content
        assert result.model=='backup:fixture-text'
        assert seen[:2]==['Bearer limited','Bearer healthy']
        if disabled_backup:
            assert attempts == [("primary:fixture-text", "backup:fixture-text")]
        # The optional history-summary manager is a separate exact-model call.
        assert all(key=='Bearer limited' for key in seen[2:])
        assert len(seen)<=5
        rows=await (await db._conn.execute('select model,sum(input_tokens),sum(output_tokens) from usage_log group by model')).fetchall()
        assert [tuple(row) for row in rows]==[('backup:fixture-text',100,5)]
    finally:
        if dispatcher is not None:await dispatcher.shutdown()
        await db.close();server.shutdown();server.server_close();thread.join(timeout=2);reset_breaker()
