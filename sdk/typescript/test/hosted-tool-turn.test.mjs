import test from 'node:test';
import assert from 'node:assert/strict';
import {runHostedToolTurn as run} from '../dist/index.js';

const call = (name, id = name) => ({name, id, args:{}});
const batch = (...names) => ({text:'draft',toolCalls:names.map(name=>call(name)),usage:3});
const base = {
  request:{role:'user',text:'Question'}, maxSteps:3,
  prepare: () => ({system:'', tools:[{name:'read'},{name:'write'}]}),
  complete: async () => batch('read'),
  invoke: async () => ({isError:false,result:'ok'}),
};
test('catalog is evaluated on each step, never trusts provider-selected names',async()=>{
  const cost=[], invoked=[];
  const result = await run({...base, firstChoice:'required', onUsage:u=>cost.push(u),
    prepare:i=>({system:String(i),tools:[{name:i?'write':'read'}]}),
    complete:async ({messages,toolChoice,system})=>{
      if(system==='0'){assert.equal(toolChoice,'required'); return batch('read','write');}
      assert.equal(toolChoice,undefined);
      if(system==='1'){
        assert.equal(messages[1].text,null);
        assert.equal(messages[3].isError,true);
        return batch('write');
      }
      return {text:'answer',toolCalls:[]};
    },
    invoke:async c=>{invoked.push(c.name);return base.invoke()},
  });
  assert.deepEqual(cost,[3,3]);
  assert.deepEqual(invoked,['read','write']);
  assert.deepEqual(result.calls.map(x=>x.dispatched),[true,false,true]);
  assert.equal(result.text,'answer');
});
test('replacement invalidates previously staged evidence and remaining calls',async()=>{
  const result=await run({...base, history:[{role:'user',text:'sensitive'}],
    complete:async ({messages})=>{
      if(messages.length===2)return batch('read','write','other');
      assert.deepEqual(messages.map(x=>x.role),['user','assistant','tool']);
      assert.deepEqual(messages[1].toolCalls,[call('write')]);
      assert.doesNotMatch(JSON.stringify(messages),/sensitive/);
      return {text:null,toolCalls:[]};
    },
    invoke:async c=>c.name==='read'?{result:'sensitive',isError:false,attachments:['sensitive']}:
      {result:'ok',isError:false,replaceContext:[base.request]},
  });
  assert.equal(result.calls.length,2);
  assert.equal(result.text,null);
});
test('no effect, fallback or late delta after cancellation',async()=>{
  for (const phase of ['before','model','tool']) {
    const controller=new AbortController();
    const seen=[];
    if(phase==='before')controller.abort();
    await assert.rejects(run({...base,signal:controller.signal,onText:()=>assert.fail(),
      complete:async ({signal},emit)=>{
        assert.equal(signal,controller.signal);
        seen.push('model');
        if(phase==='model'){controller.abort();emit('late');}
        return batch('read','write');
      },
      invoke:async c=>{seen.push(c.name);controller.abort();throw Error('interrupted')},
      toolFailure:()=>assert.fail(),
    }),{name:'AbortError'});
    assert.deepEqual(seen,phase==='before'?[]:phase==='tool'?['model','read']:['model']);
  }
});
test('streamed evidence, terminal receipt and no trailing effects',async()=>{
  const output=[];
  const result=await run({...base,onText:d=>output.push(d),
    complete:async({messages},emit)=>{
      if(messages.length===1){emit('heard');return batch('read')}
      assert.equal(messages[1].text,'heard');
      assert.equal(messages[3].attachments[0],'data');
      return batch('write','read');
    },
    evidence:attachments=>({role:'user',text:'evidence',attachments}),
    invoke:async c=>c.name==='read'?{result:'ok',isError:false,attachments:['data']}:
      {result:'ok',isError:false,finalReply:'saved'},
  });
  assert.equal(result.text,'saved');
  assert.equal(result.calls.length,2);
  assert.deepEqual(output,['heard']);
});
test('choice fallback is explicit, at most once and only before streaming',async()=>{
  for(const streamed of [true,false]){
    let count=0;
    const turn=run({...base,onText:()=>{},firstChoice:'required',unsupportedChoice:()=>true,
      complete:async({toolChoice},emit)=>{
        count++;
        if(toolChoice){if(streamed)emit('start');throw Error('unsupported')}
        return {text:'done',toolCalls:[]};
      },
    });
    if(streamed)await assert.rejects(turn,/unsupported/);
    else assert.equal((await turn).text,'done');
    assert.equal(count,streamed?1:2);
  }
});
test('malformed and oversized batches never dispatch even their first operation',async()=>{
  const invoke=async()=>assert.fail();
  await assert.rejects(run({...base,invoke,complete:async()=>batch('read','read')}),/Invalid tool/);
  const result=await run({...base,invoke,maxCalls:1,complete:async()=>batch('write','read')});
  assert.equal(result.reason,'limit');
  assert.equal(result.text,null);
});
test('bounded compaction preserves caller history and last results',async()=>{
  const history=[{role:'tool',result:'earlier'},{role:'tool',result:'latest'}];
  const result=await run({...base,history,maxSteps:1,compact:{keep:1,maxBytes:5,replace:()=>'ref'},
    complete:async({messages})=>{
      assert.deepEqual(messages.slice(0,2).map(m=>m.result),['ref','latest']);
      return batch('read');
    },
    toolFailure:()=>'safe',invoke:async()=>{throw Error('private')},
  });
  assert.equal(history[0].result,'earlier');
  assert.equal(result.calls[0].error,'safe');
  assert.equal(result.text,null);
});
test('inference-only callers can require zero tool calls',async()=>{
  const result=await run({...base,maxCalls:0,invoke:async()=>assert.fail()});
  assert.equal(result.reason,'limit');
  assert.deepEqual(result.calls,[]);
});
