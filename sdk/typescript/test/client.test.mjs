import assert from 'node:assert/strict';
import test from 'node:test';
import {createServer} from 'node:http';
import {RunClient, AcceptanceUncertain, RunAdmissionPending} from '../dist/index.js';

test('a lost acceptance does not resubmit a possible external effect', async () => {
  let submissions=0;
  const server=createServer((request,response) => {
    if(request.method==='POST') { submissions++; request.socket.destroy(); return; }
    response.setHeader('Content-Type','application/json');
    response.end(JSON.stringify({run_id:'run',session_id:'s',tenant_id:'t',status:'success',request_digest:'digest',output:'persisted',cancel_requested:false}));
  });
  await new Promise(resolve => server.listen(0,'127.0.0.1',resolve));
  try {
    const client=new RunClient(`http://127.0.0.1:${server.address().port}`,()=>({Authorization:'Bearer fixture'}));
    await assert.rejects(()=>client.submit({run_id:'run',session_id:'s',idempotency_key:'run',input:'execute'}),AcceptanceUncertain);
    assert.equal((await client.get('run')).output,'persisted');
    assert.equal(submissions,1);
  } finally { await new Promise(resolve=>server.close(resolve)); }
});

test('replay stops when cancelled or when the server repeats a cursor', async () => {
  const client = new RunClient('http://localhost', () => ({}));
  let pages = 0;
  client.eventsPage = async (_id, after) => {
    pages++;
    return {events: [{cursor: after + 1}], cursor: after + 1, has_more: true};
  };
  for await (const event of client.iterEvents('run')) {
    if (event.cursor === 12) break;
  }
  assert.equal(pages, 12);
  client.eventsPage = async () => ({events: [], cursor: 0, has_more: true});
  await assert.rejects(() => client.iterEvents('run').next(), /did not advance/);
});

test('a matching deferred-admission receipt exposes the retry interval; other 503s remain uncertain', async () => {
  let submissions = 0;
  const server = createServer(async (request, response) => {
    submissions++;
    let body = '';
    for await (const chunk of request) body += chunk;
    assert.equal(JSON.parse(body).admission_policy, 'defer-unready');
    response.writeHead(503, {'Content-Type': 'application/json', 'Retry-After': '7'});
    response.end(JSON.stringify({error: 'run_admission_pending', retry_after_seconds: submissions === 1 ? 7 : 8}));
  });
  await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  try {
    const client = new RunClient(`http://127.0.0.1:${server.address().port}`, () => ({}));
    const input = {run_id: 'r', session_id: 's', idempotency_key: 'r', input: 'trial', admission_policy: 'defer-unready'};
    await assert.rejects(() => client.submit(input), error => error instanceof RunAdmissionPending && error.retryAfterSeconds === 7);
    await assert.rejects(() => client.submit(input), AcceptanceUncertain);
    assert.equal(submissions, 2);
  } finally {
    await new Promise(resolve => server.close(resolve));
  }
});


test('failed-operation resume keeps the logical origin and key; uncertain acceptance is not replayed', async () => {
  const bodies = [];
  const record = {run_id:'origin-a',origin_run_id:'origin-a',segment_run_id:'segment-a',segment:1,
    session_id:'session-a',tenant_id:'tenant-a',status:'running',request_digest:'digest-a',output:null,cancel_requested:false};
  const server = createServer(async (request, response) => {
    assert.equal(request.method, 'POST');
    assert.equal(request.url, '/api/v1/runs/origin-a/resume');
    let body = '';
    for await (const chunk of request) body += chunk;
    bodies.push(JSON.parse(body));
    if (bodies.length === 1) { request.socket.destroy(); return; }
    response.setHeader('Content-Type','application/json');
    response.end(JSON.stringify(record));
  });
  await new Promise(resolve => server.listen(0,'127.0.0.1',resolve));
  try {
    const client = new RunClient(`http://127.0.0.1:${server.address().port}`, () => ({}));
    await assert.rejects(() => client.resume('origin-a','session-a','recovery-a'),
      error => error instanceof AcceptanceUncertain && error.runId === 'origin-a');
    assert.equal(bodies.length,1);
    assert.deepEqual(await client.resume('origin-a','session-a','recovery-a'), record);
    assert.deepEqual(bodies,[{session_id:'session-a',idempotency_key:'recovery-a'},
      {session_id:'session-a',idempotency_key:'recovery-a'}]);
  } finally { await new Promise(resolve=>server.close(resolve)); }
});

test('requirements discovery binds identity and explicit revision; uncertain post is never replayed', async () => {
  const calls=[];
  const options={origin_run_id:'origin-a',segment_run_id:'segment-a',tenant_id:'tenant-a',session_id:'session-a',
    status:'success',eligible:true,intent:'requirements',requirements_revision:'review-b',reason:null};
  const server=createServer(async(request,response)=>{
    let raw=''; for await(const chunk of request) raw+=chunk;
    calls.push([request.method,request.url,raw ? JSON.parse(raw) : null]);
    if(request.method==='POST'){request.socket.destroy();return;}
    response.setHeader('Content-Type','application/json'); response.end(JSON.stringify(options));
  });
  await new Promise(resolve=>server.listen(0,'127.0.0.1',resolve));
  try{
    const client=new RunClient(`http://127.0.0.1:${server.address().port}`,()=>({}));
    assert.deepEqual(await client.resumeOptions('origin-a','session-a'),options);
    await assert.rejects(()=>client.resumeRequirements('origin-a','session-a','revision-a','segment-a','review-b'),AcceptanceUncertain);
    assert.deepEqual(calls,[['GET','/api/v1/runs/origin-a/resume?session_id=session-a',null],
      ['POST','/api/v1/runs/origin-a/resume',{session_id:'session-a',idempotency_key:'revision-a',intent:'requirements',
        expected_segment_run_id:'segment-a',requirements_revision:'review-b'}]]);
  }finally{await new Promise(resolve=>server.close(resolve));}
});

test('final answer uses the origin and preserves the completion segment, order and verified credits', async () => {
  const attachment = {artifact_id: 'document', type: 'file'};
  const block = {version: 1, type: 'list', title: 'Summary', fallback: 'First', items: [{title: 'First'}]};
  const result = {run_id: 'origin', segment_run_id: 'resumed', final_answer: {
    text: 'Results: First', attachments: [attachment],
    parts: [{kind: 'text', text: 'Results: '}, {kind: 'ui_block', block}, {kind: 'attachment', attachment}],
    result_attributions: [{
      label: 'Fixture Data Office', url: 'https://example.org/dataset', logo_url: 'https://assets.example.org/source.svg',
    }],
  }};
  const server = createServer((req, res) => {
    if (req.method !== 'GET' || req.url !== '/api/v1/runs/origin/final-answer') res.statusCode = 404;
    res.setHeader('Content-Type', 'application/json');
    res.end(JSON.stringify(result));
  });
  await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  try {
    const client = new RunClient('http://127.0.0.1:' + server.address().port, () => ({}));
    assert.deepEqual(await client.finalAnswer('origin'), result);
  } finally {
    await new Promise(resolve => server.close(resolve));
  }
});

test('an event is sent once; a lost response is uncertain and a refusal keeps its status', async () => {
  const seen = [];
  const server = createServer(async (request, response) => {
    let body = '';
    for await (const chunk of request) body += chunk;
    seen.push([request.method, request.url, JSON.parse(body)]);
    if (seen.length === 2) { request.socket.destroy(); return; }
    response.writeHead(seen.length === 3 ? 403 : 202, {'Content-Type': 'application/json'});
    response.end(JSON.stringify(seen.length === 3 ? {error: 'forbidden'}
      : {run_id: 'origin/a', key: 'approval', status: 'delivered'}));
  });
  await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  try {
    const client = new RunClient(`http://127.0.0.1:${server.address().port}`, () => ({}));
    const send = () => client.signal('origin/a', 'session-a', 'approval', {approved: true});
    assert.equal((await send()).status, 'delivered');
    await assert.rejects(send, AcceptanceUncertain);
    await assert.rejects(send, error => !(error instanceof AcceptanceUncertain) && error.status === 403);
    assert.deepEqual(seen[0], ['POST', '/api/v1/runs/origin%2Fa/signals/approval',
      {session_id: 'session-a', value: {approved: true}}]);
    assert.equal(seen.length, 3);
  } finally {
    await new Promise(resolve => server.close(resolve));
  }
});
