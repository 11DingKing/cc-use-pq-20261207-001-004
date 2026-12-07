import assert from 'node:assert/strict';
import test from 'node:test';
import { mkdtemp,rm } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { DatabaseSync } from 'node:sqlite';
import { fixture,fails } from './fixture.js';
import { start } from '../gateway/server.js';
import { transport } from '../gateway/client/transport.js';
import { localProcessor } from '../gateway/client/settlement-store.js';
import { openStore } from '../gateway/persistence/store.js';
import { inspectState } from '../gateway/operators/oversight.js';
import { verifyJournal } from '../gateway/persistence/journal.js';
import { decodeKey,mac,seal,secret } from '../gateway/protocol/seals.js';

test('recovery window gates evidence and evidence must be authentic, scoped and timely',async t=>{
  const f=await fixture(t);
  await f.event();
  const a=await f.admit('alice');
  const order=await f.begin('alice',a);
  await f.claim(order);
  const processor=localProcessor(join(f.root,'processor.sqlite'),f.processorKey);
  t.after(()=>processor.close());
  const work={checkout:order.id,request:'order-a',event:'show'};
  await fails(f.recover(order.id,processor.attest(work,f.now())),409,'RECOVERY_WINDOW_CLOSED');
  await fails(f.openRecovery(2),409,'EVENT_VERSION_CHANGED');
  await fails(f.call('desk','recovery','POST',{expectedVersion:1,windowMs:1000}),403,'ROLE_FORBIDDEN');
  const opened=await f.openRecovery(1,3000);
  assert.equal(opened.recoveryUntil,f.now()+3000);
  assert.equal((await f.summary()).recoveryUntil,f.now()+3000);
  const good=processor.attest(work,f.now());
  const tampered=good.slice(0,-1)+(good.endsWith('a')?'b':'a');
  await fails(f.recover(order.id,tampered),403,'INVALID_EVIDENCE');
  const other=await f.admit('bea');
  const otherOrder=await f.begin('bea',other,'order-b');
  await fails(f.recover(otherOrder.id,good),403,'EVIDENCE_SCOPE_MISMATCH');
  const sign=claims=>seal(decodeKey(f.processorKey),'evidence',claims);
  const base={event:'show',checkout:order.id,request:'order-a',kind:'not_received',
    reference:'x-1',issuedAt:f.now(),expiresAt:f.now()+1000};
  await fails(f.recover(order.id,sign({...base,event:'other'})),403,'EVIDENCE_SCOPE_MISMATCH');
  await fails(f.recover(order.id,sign({...base,request:'order-b'})),403,'EVIDENCE_SCOPE_MISMATCH');
  await fails(f.recover(order.id,sign({...base,expiresAt:f.now()+400000})),403,'INVALID_EVIDENCE');
  const incomplete={event:'show',checkout:order.id,request:'order-a',kind:'not_received',
    issuedAt:f.now(),expiresAt:f.now()+1000};
  await fails(f.recover(order.id,sign(incomplete)),403,'INVALID_EVIDENCE');
  await fails(
    f.recover(order.id,sign({...base,issuedAt:f.now()+5000,expiresAt:f.now()+6000})),
    403,'EVIDENCE_NOT_YET_VALID');
  const stale=processor.attest(work,f.now(),1000);
  f.advanceClock(1001);
  await fails(f.recover(order.id,stale),410,'EVIDENCE_EXPIRED');
  f.advanceClock(2000);
  await fails(f.recover(order.id,processor.attest(work,f.now())),409,'RECOVERY_WINDOW_CLOSED');
  f.advanceClock(90000);
  await fails(f.openRecovery(2),409,'EVENT_CLOSED');
});

test('accepted evidence records the original assignment and late confirmations reconcile to it',async t=>{
  const f=await fixture(t);
  await f.event();
  const a=await f.admit('alice');
  const order=await f.begin('alice',a);
  const assignment=await f.claim(order);
  const processor=localProcessor(join(f.root,'processor.sqlite'),f.processorKey);
  t.after(()=>processor.close());
  const result=processor.settle({checkout:order.id,request:'order-a',event:'show'});
  await f.openRecovery(1);
  const evidence=processor.attest({checkout:order.id,request:'order-a',event:'show'},f.now());
  const recovered=await f.recover(order.id,evidence);
  assert.equal(recovered.status,'accepted');
  assert.equal(recovered.repeated,false);
  assert.equal(recovered.recovery.kind,'accepted');
  assert.equal(recovered.recovery.reference,result.reference);
  assert.equal((await f.summary()).occupancy.processing,0);
  assert.equal((await f.turn('alice')).status,'done');
  const again=await f.recover(order.id,evidence);
  assert.equal(again.repeated,true);
  const late=await f.settle(assignment,result.reference);
  assert.equal(late.repeated,true);
  assert.equal(late.completedAt,recovered.recovery.recordedAt);
  await fails(f.settle(assignment,'other-reference'),409,'CHECKOUT_RESULT_CONFLICT');
  await fails(f.settle(assignment,result.reference,'work-a','declined'),409,'CHECKOUT_RESULT_CONFLICT');
  const view=await f.call('alice','checkouts/'+order.id);
  assert.equal(view.resolution.basis,'processor_evidence');
  assert.equal(view.resolution.kind,'accepted');
  const trace=await f.call('op','trace/'+a.turn);
  assert.equal(trace.checkout.recovery.kind,'accepted');
  assert.equal(trace.checkout.completion.outcome,'accepted');
  assert.equal((await f.history()).filter(e=>e.kind==='checkout.recovered').length,1);
});

test('recoverable and unprovable settlements coexist: only proven capacity reopens the queue',async t=>{
  const f=await fixture(t);
  await f.event('show',{capacity:2,pace:10});
  const processor=localProcessor(join(f.root,'processor.sqlite'),f.processorKey);
  t.after(()=>processor.close());
  for(const name of ['alice','bea','cy','dan']){
    await f.enrol(name);
    await f.joinLine(name);
  }
  await f.advance();
  const aPermit=await f.turn('alice');
  const bPermit=await f.turn('bea');
  const aOrder=await f.begin('alice',aPermit,'order-a');
  const bOrder=await f.begin('bea',bPermit,'order-b');
  await f.claim(aOrder);
  const bClaim=await f.claim(bOrder);
  processor.settle({checkout:aOrder.id,request:'order-a',event:'show'});
  assert.equal((await f.advance()).issued.length,0);
  assert.equal((await f.preview()).occupancy.processing,2);
  await f.openRecovery(1);
  const accepted=await f.recover(aOrder.id,
    processor.attest({checkout:aOrder.id,request:'order-a',event:'show'},f.now()));
  assert.equal(accepted.status,'accepted');
  const voided=await f.recover(bOrder.id,
    processor.attest({checkout:bOrder.id,request:'order-b',event:'show'},f.now()));
  assert.equal(voided.status,'voided');
  assert.equal((await f.summary()).occupancy.processing,0);
  const continued=await f.advance();
  assert.equal(continued.issued.length,2);
  const cPermit=await f.turn('cy');
  const dPermit=await f.turn('dan');
  const cOrder=await f.begin('cy',cPermit,'order-c');
  const dOrder=await f.begin('dan',dPermit,'order-d');
  await f.claim(cOrder);
  await f.claim(dOrder);
  await f.enrol('eve');
  const eTurn=await f.joinLine('eve');
  assert.equal((await f.advance()).issued.length,0);
  assert.equal((await f.summary()).occupancy.processing,2);
  await f.recover(cOrder.id,
    processor.attest({checkout:cOrder.id,request:'order-c',event:'show'},f.now()));
  const reopened=await f.advance();
  assert.deepEqual(reopened.issued.map(x=>x.turn),[eTurn.turn]);
  assert.equal((await f.summary()).occupancy.processing,1);
  assert.equal((await f.turn('bea')).status,'done');
  assert.equal((await f.turn('bea')).reason,'no_effect');
  const bView=await f.call('bea','checkouts/'+bOrder.id);
  assert.equal(bView.status,'voided');
  assert.equal(bView.resolution.basis,'processor_evidence');
  assert.equal(bView.resolution.kind,'not_received');
  const dView=await f.call('dan','checkouts/'+dOrder.id);
  assert.equal(dView.resolution.basis,'awaiting_worker');
  const repeat=await f.begin('bea',bPermit,'order-b');
  assert.equal(repeat.id,bOrder.id);
  assert.equal(repeat.status,'voided');
  await fails(f.begin('bea',bPermit,'order-b-late'),409,'PERMIT_ALREADY_USED');
  await fails(f.req('work-a','work/'+bOrder.id+'/outcome','POST',
    {token:bClaim.token,outcome:'accepted',reference:'late-ref'}),409,'CHECKOUT_RESULT_CONFLICT');
  await fails(f.req('work-a','work/'+bOrder.id+'/release','POST',
    {token:bClaim.token,reason:'not_started'}),409,'CHECKOUT_NOT_ASSIGNED');
  await fails(f.claim(bOrder,'work-b'),409,'CHECKOUT_NOT_PENDING');
  assert.deepEqual((await f.call('work-a','work')).map(x=>x.id),[dOrder.id]);
  f.advanceClock(30001);
  assert.deepEqual((await f.call('op','review')).map(x=>x.id),[dOrder.id]);
  const stats=await f.req('audit','integrity');
  assert.deepEqual(stats.state,{turns:5,permits:5,checkouts:4,outcomes:1,recovered:3});
});

test('evidence respects checkout state, reference uniqueness and prior resolutions',async t=>{
  const f=await fixture(t);
  await f.event('show',{capacity:3,pace:10});
  await f.event('other');
  const processor=localProcessor(join(f.root,'processor.sqlite'),f.processorKey);
  t.after(()=>processor.close());
  const sign=claims=>seal(decodeKey(f.processorKey),'evidence',claims);
  const a=await f.admit('alice');
  const aOrder=await f.begin('alice',a,'order-a');
  await f.openRecovery(1);
  const crafted=kind=>sign({event:'show',checkout:aOrder.id,request:'order-a',kind,
    reference:'crafted-'+kind,issuedAt:f.now(),expiresAt:f.now()+60000});
  await fails(f.recover(aOrder.id,crafted('accepted')),409,'EVIDENCE_STATE_CONFLICT');
  const voided=await f.recover(aOrder.id,
    processor.attest({checkout:aOrder.id,request:'order-a',event:'show'},f.now()));
  assert.equal(voided.status,'voided');
  assert.equal((await f.summary()).occupancy.processing,0);
  const repeat=await f.recover(aOrder.id,
    processor.attest({checkout:aOrder.id,request:'order-a',event:'show'},f.now()));
  assert.equal(repeat.repeated,true);
  await fails(f.recover(aOrder.id,crafted('accepted')),409,'CHECKOUT_RESULT_CONFLICT');
  const b=await f.admit('bea');
  const bOrder=await f.begin('bea',b,'order-b');
  await f.settle(await f.claim(bOrder),'shared-ref');
  const c=await f.admit('cy');
  const cOrder=await f.begin('cy',c,'order-c');
  await f.claim(cOrder);
  const reused=sign({event:'show',checkout:cOrder.id,request:'order-c',kind:'accepted',
    reference:'shared-ref',issuedAt:f.now(),expiresAt:f.now()+60000});
  await fails(f.recover(cOrder.id,reused),409,'PROCESSOR_REFERENCE_USED');
  await fails(f.recover('0'.repeat(64),reused),404,'CHECKOUT_UNKNOWN');
  await fails(f.recover(bOrder.id,reused,'other'),404,'CHECKOUT_UNKNOWN');
});

test('recovery outcomes survive restart and tampering with recovery records is detected',async t=>{
  const f=await fixture(t);
  await f.event();
  const processor=localProcessor(join(f.root,'processor.sqlite'),f.processorKey);
  t.after(()=>processor.close());
  const a=await f.admit('alice');
  const aOrder=await f.begin('alice',a,'order-a');
  await f.claim(aOrder);
  const b=await f.admit('bea');
  const bOrder=await f.begin('bea',b,'order-b');
  await f.claim(bOrder);
  await f.openRecovery(1);
  await f.recover(aOrder.id,processor.attest({checkout:aOrder.id,request:'order-a',event:'show'},f.now()));
  processor.settle({checkout:bOrder.id,request:'order-b',event:'show'});
  await f.recover(bOrder.id,processor.attest({checkout:bOrder.id,request:'order-b',event:'show'},f.now()));
  await f.restart();
  assert.equal((await f.call('alice','checkouts/'+aOrder.id)).status,'voided');
  assert.equal((await f.call('bea','checkouts/'+bOrder.id)).status,'accepted');
  const stats=await f.req('audit','integrity');
  assert.deepEqual(stats.state,{turns:2,permits:2,checkouts:2,outcomes:1,recovered:2});
  await f.stop();
  let db=new DatabaseSync(f.location);
  try{
    db.prepare("DELETE FROM recoveries WHERE kind='not_received'").run();
  }finally{
    db.close();
  }
  await fails(start({location:f.location,master:f.master,admin:f.admin,processorKey:f.processorKey}),
    500,'STATE_INTEGRITY');
  db=new DatabaseSync(f.location);
  try{
    db.prepare('INSERT INTO recoveries VALUES (?,?,?,?,?,?,?)')
      .run(aOrder.id,'not_received','x-restored','e',1,'op',1);
    db.prepare("UPDATE checkouts SET status='assigned' WHERE id=?").run(aOrder.id);
  }finally{
    db.close();
  }
  await fails(start({location:f.location,master:f.master,admin:f.admin,processorKey:f.processorKey}),
    500,'STATE_INTEGRITY');
});

test('voided assignments release the worker and do not block staff disable',async t=>{
  const f=await fixture(t);
  await f.event();
  const processor=localProcessor(join(f.root,'processor.sqlite'),f.processorKey);
  t.after(()=>processor.close());
  const a=await f.admit('alice');
  const order=await f.begin('alice',a);
  await f.claim(order);
  await fails(f.req('admin','staff/work-a/disable','POST'),409,'WORKER_HAS_ASSIGNMENTS');
  await f.openRecovery(1);
  await f.recover(order.id,processor.attest({checkout:order.id,request:'order-a',event:'show'},f.now()));
  assert.equal((await f.req('admin','staff/work-a/disable','POST')).repeated,false);
});

test('evidence submission reports unavailability when no processor key is configured',async t=>{
  const f=await fixture(t);
  await f.event();
  const a=await f.admit('alice');
  const order=await f.begin('alice',a);
  await f.claim(order);
  await f.stop();
  const service=await start({location:f.location,master:f.master,admin:f.admin,clock:()=>f.now()});
  t.after(()=>service.close());
  const op=transport(service.origin,f.credentials.op);
  await op.send('/v1/events/show/recovery','POST',{expectedVersion:1,windowMs:60000});
  await assert.rejects(
    op.send('/v1/events/show/recovery/'+order.id,'POST',{evidence:'AAAA.'+'0'.repeat(64)}),
    error=>{
      assert.equal(error.status,503);
      assert.equal(error.message,'RECOVERY_UNAVAILABLE');
      return true;
    });
});

const schemaV1=`
CREATE TABLE meta (
  name TEXT PRIMARY KEY,
  value TEXT NOT NULL
) STRICT;
CREATE TABLE staff (
  name TEXT PRIMARY KEY,
  role TEXT NOT NULL CHECK(role IN ('admin','registrar','operator','worker','auditor')),
  credential TEXT NOT NULL UNIQUE,
  disabled_at INTEGER
) STRICT;
CREATE TABLE events (
  id TEXT PRIMARY KEY,
  title TEXT NOT NULL,
  opens_at INTEGER NOT NULL,
  closes_at INTEGER NOT NULL,
  capacity INTEGER NOT NULL CHECK(capacity>0),
  pace INTEGER NOT NULL CHECK(pace>0),
  interval_ms INTEGER NOT NULL CHECK(interval_ms>0),
  permit_ms INTEGER NOT NULL CHECK(permit_ms>0),
  version INTEGER NOT NULL DEFAULT 1,
  paused INTEGER NOT NULL DEFAULT 0 CHECK(paused IN (0,1)),
  CHECK(closes_at>opens_at)
) STRICT;
CREATE TABLE attendees (
  event TEXT NOT NULL REFERENCES events(id),
  subject TEXT NOT NULL,
  credential TEXT NOT NULL UNIQUE,
  enrolled_at INTEGER NOT NULL,
  suspended_at INTEGER,
  PRIMARY KEY(event,subject)
) STRICT;
CREATE TABLE queue (
  turn INTEGER PRIMARY KEY,
  event TEXT NOT NULL,
  subject TEXT NOT NULL,
  joined_at INTEGER NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('waiting','offered','processing','done','cancelled','expired')),
  exit_reason TEXT,
  UNIQUE(event,subject),
  FOREIGN KEY(event,subject) REFERENCES attendees(event,subject)
) STRICT;
CREATE INDEX event_waiting ON queue(event,turn) WHERE status='waiting';
CREATE TABLE allowances (
  id TEXT PRIMARY KEY,
  turn INTEGER NOT NULL UNIQUE REFERENCES queue(turn),
  event TEXT NOT NULL REFERENCES events(id),
  issued_at INTEGER NOT NULL,
  deadline INTEGER NOT NULL,
  generation INTEGER NOT NULL,
  kind TEXT NOT NULL CHECK(kind IN ('offered','expired','revoked','used')),
  CHECK(deadline>issued_at)
) STRICT;
CREATE INDEX event_offers ON allowances(event,deadline) WHERE kind='offered';
CREATE INDEX event_pacing ON allowances(event,issued_at);
CREATE TABLE checkouts (
  id TEXT PRIMARY KEY,
  allowance TEXT NOT NULL UNIQUE REFERENCES allowances(id),
  event TEXT NOT NULL REFERENCES events(id),
  request TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('pending','assigned','accepted','declined')),
  worker TEXT REFERENCES staff(name),
  claimed_at INTEGER,
  worker_deadline INTEGER,
  work_token TEXT UNIQUE,
  UNIQUE(event,request)
) STRICT;
CREATE INDEX pending_jobs ON checkouts(event,created_at,id) WHERE status='pending';
CREATE TABLE outcomes (
  checkout TEXT PRIMARY KEY REFERENCES checkouts(id),
  worker TEXT NOT NULL REFERENCES staff(name),
  outcome TEXT NOT NULL CHECK(outcome IN ('accepted','declined')),
  processor_reference TEXT NOT NULL UNIQUE,
  request_hash TEXT NOT NULL,
  recorded_at INTEGER NOT NULL
) STRICT;
CREATE TABLE reviews (
  checkout TEXT NOT NULL REFERENCES checkouts(id),
  assignment INTEGER NOT NULL,
  severity TEXT NOT NULL,
  detail TEXT NOT NULL,
  reported_at INTEGER NOT NULL,
  actor TEXT NOT NULL REFERENCES staff(name),
  PRIMARY KEY(checkout,assignment)
) STRICT;
CREATE TABLE journal (
  sequence INTEGER PRIMARY KEY,
  at INTEGER NOT NULL,
  actor TEXT NOT NULL,
  kind TEXT NOT NULL,
  event TEXT,
  target TEXT NOT NULL,
  data TEXT NOT NULL,
  previous TEXT NOT NULL,
  commitment TEXT NOT NULL UNIQUE
) STRICT;
PRAGMA user_version=1;
`;

test('databases written by schema version 1 migrate preserving in-flight settlements',async t=>{
  const root=await mkdtemp(join(tmpdir(),'venue-entry-'));
  t.after(()=>rm(root,{recursive:true,force:true}));
  const location=join(root,'venue.sqlite');
  const master=decodeKey(secret());
  const sqlite=new DatabaseSync(location);
  sqlite.exec('PRAGMA foreign_keys=ON');
  sqlite.exec(schemaV1);
  sqlite.prepare('INSERT INTO meta VALUES (?,?)').run('master',mac(master,'master','database'));
  sqlite.prepare("INSERT INTO staff(name,role,credential) VALUES ('admin','admin','x'),('w','worker','y')").run();
  sqlite.prepare("INSERT INTO events VALUES ('show','Local music hall',1000,90000,2,2,1000,4000,1,0)").run();
  sqlite.prepare("INSERT INTO attendees VALUES ('show','subj','cred',1000,NULL)").run();
  sqlite.prepare("INSERT INTO queue VALUES (1,'show','subj',1000,'processing',NULL)").run();
  sqlite.prepare("INSERT INTO allowances VALUES ('perm',1,'show',1000,5000,1,'used')").run();
  sqlite.prepare("INSERT INTO checkouts VALUES ('c1','perm','show','req',2000,'assigned','w',2000,32000,'tok')").run();
  sqlite.close();
  const db=openStore(location,master);
  try{
    assert.equal(db.one('PRAGMA user_version').user_version,2);
    const checkout=db.one('SELECT * FROM checkouts WHERE id=?','c1');
    assert.equal(checkout.status,'assigned');
    assert.equal(checkout.worker,'w');
    assert.equal(db.one('SELECT recovery_until FROM events WHERE id=?','show').recovery_until,null);
    db.atomic(()=>{
      verifyJournal(db);
      assert.deepEqual(inspectState(db),{turns:1,permits:1,checkouts:1,outcomes:0,recovered:0});
    });
  }finally{
    db.close();
  }
  const reopened=openStore(location,master);
  reopened.close();
});
