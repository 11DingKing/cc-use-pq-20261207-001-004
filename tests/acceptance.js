import assert from 'node:assert/strict';
import { join } from 'node:path';
import { fixture } from './fixture.js';
import { worker } from '../gateway/client/worker.js';
import { localProcessor,settlementStore } from '../gateway/client/settlement-store.js';

let cleanup;
const f=await fixture({after(fn){cleanup=fn;}});
const store=settlementStore(join(f.root,'worker.sqlite'));
const processor=localProcessor(join(f.root,'processor.sqlite'),f.processorKey);
try {
  await f.event('show',{capacity:1,pace:1,permitMs:10000});
  await f.enrol('alice');
  await f.enrol('bea');
  const first=await f.joinLine('alice');
  const second=await f.joinLine('bea');
  const round=await f.advance();
  assert.deepEqual(round.issued.map(x=>x.turn),[first.turn]);
  const permit=await f.turn('alice');
  const checkout=await f.begin('alice',permit);
  const same=await f.begin('alice',permit);
  assert.equal(same.repeated,true);
  assert.equal(checkout.id,same.id);
  await f.call('op','gate','POST',{expectedVersion:1,action:'pause',reason:'Payment path under review'});
  const interrupted={
    async send(path,method,body){
      const result=await f.link('work-a').send(path,method,body);
      if(path.endsWith('/outcome'))throw new Error('Acknowledgement lost');
      return result;
    }
  };
  const incomplete=await worker({client:interrupted,store,processor}).drain('show');
  assert.equal(incomplete.errors[0].code,'Acknowledgement lost');
  assert.equal((await f.turn('bea')).status,'waiting');
  await f.restart();
  const retried=await worker({client:f.link('work-a'),store,processor}).drain('show');
  assert.equal(retried.completed[0].outcome,'accepted');
  assert.equal((await f.summary()).settlements.accepted,1);
  f.advanceClock(1000);
  await f.call('op','gate','POST',{expectedVersion:2,action:'resume',reason:'Processor current'});
  const continued=await f.advance();
  assert.deepEqual(continued.issued.map(x=>x.turn),[second.turn]);
  const recovery=await f.req('audit','integrity');
  assert.deepEqual(recovery.state,{turns:2,permits:2,checkouts:1,outcomes:1,recovered:0});
  const beaPermit=await f.turn('bea');
  const beaOrder=await f.begin('bea',beaPermit,'order-b');
  await f.enrol('cara');
  const caraTurn=await f.joinLine('cara');
  const vanished=await f.claim(beaOrder);
  const attempted=await worker({client:f.link('work-a'),store,processor:{
    settle(){throw new Error('Processor offline');}
  }}).drain('show');
  assert.equal(attempted.errors[0].code,'Processor offline');
  assert.equal(store.outstanding('show',5)[0].checkout,beaOrder.id);
  assert.equal((await f.advance()).issued.length,0);
  await f.openRecovery(3);
  const proof=processor.attest({checkout:beaOrder.id,request:'order-b',event:'show'},f.now(),60000);
  const voided=await f.recover(beaOrder.id,proof);
  assert.equal(voided.status,'voided');
  assert.equal(voided.recovery.kind,'not_received');
  f.advanceClock(1000);
  const reopened=await f.advance();
  assert.deepEqual(reopened.issued.map(x=>x.turn),[caraTurn.turn]);
  const seen=await f.call('bea','checkouts/'+beaOrder.id);
  assert.equal(seen.status,'voided');
  assert.equal(seen.resolution.basis,'processor_evidence');
  assert.equal((await f.turn('bea')).reason,'no_effect');
  const returned=await f.begin('bea',beaPermit,'order-b');
  assert.equal(returned.id,beaOrder.id);
  assert.equal(returned.status,'voided');
  await assert.rejects(f.begin('bea',beaPermit,'order-b-late'),/PERMIT_ALREADY_USED/);
  await assert.rejects(
    f.req('work-a','work/'+beaOrder.id+'/outcome','POST',
      {token:vanished.token,outcome:'accepted',reference:'late-ref'}),
    /CHECKOUT_RESULT_CONFLICT/);
  const caraPermit=await f.turn('cara');
  const caraOrder=await f.begin('cara',caraPermit,'order-c');
  await f.enrol('dan');
  const danTurn=await f.joinLine('dan');
  const lost={
    async send(path,method,body){
      if(path.endsWith('/outcome'))throw new Error('Gateway unreachable');
      return f.link('work-a').send(path,method,body);
    }
  };
  const dropped=await worker({client:lost,store,processor}).drain('show');
  assert.deepEqual(dropped.completed,[]);
  assert.equal(dropped.errors.find(e=>e.checkout===caraOrder.id).code,'Gateway unreachable');
  assert.equal(dropped.errors.find(e=>e.checkout===beaOrder.id).code,'PROCESSOR_SUBMISSION_BLOCKED');
  assert.equal((await f.summary()).occupancy.processing,1);
  const settled=processor.attest({checkout:caraOrder.id,request:'order-c',event:'show'},f.now(),60000);
  const accepted=await f.recover(caraOrder.id,settled);
  assert.equal(accepted.status,'accepted');
  f.advanceClock(1000);
  const afterEvidence=await f.advance();
  assert.deepEqual(afterEvidence.issued.map(x=>x.turn),[danTurn.turn]);
  const back=await worker({client:f.link('work-a'),store,processor}).drain('show');
  assert.equal(back.completed.length,1);
  assert.equal(back.completed[0].checkout,caraOrder.id);
  assert.equal(back.errors[0].code,'PROCESSOR_SUBMISSION_BLOCKED');
  const finalCheck=await f.req('audit','integrity');
  assert.deepEqual(finalCheck.state,{turns:4,permits:4,checkouts:3,outcomes:2,recovered:2});
  assert.equal((await f.history()).filter(e=>e.kind==='checkout.recovered').length,2);
  assert.equal((await f.history()).filter(e=>e.kind==='checkout.completed').length,1);
  console.log(JSON.stringify({
    firstTurn:first.turn,retryCheckout:same.id,firstOutcome:retried.completed[0].outcome,
    nextTurn:second.turn,integrity:recovery,
    voidedCheckout:voided.id,voidedBasis:seen.resolution.basis,recoveredTurn:caraTurn.turn,
    evidenceAccepted:accepted.id,reconciledOnReturn:back.completed[0].checkout,
    blockedLateSubmission:back.errors[0].code,finalIntegrity:finalCheck
  },null,2));
}finally{
  store.close();
  processor.close();
  await cleanup();
}
