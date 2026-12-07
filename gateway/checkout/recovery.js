import { choice,hex,key,record,requireWhen,serial } from '../protocol/input.js';
import { mac,sha,same,unseal } from '../protocol/seals.js';
import { eventView,getEvent,phase } from '../operators/events.js';
import { loadOrder } from './orders.js';
import { writeEvent } from '../persistence/journal.js';

const MAX_EVIDENCE_MS = 300_000;
const MAX_WINDOW_MS = 3_600_000;

export function openRecovery(db,actor,id,input,at) {
  record(input,['expectedVersion','windowMs']);
  const event = getEvent(db,id);
  serial(input.expectedVersion,'expectedVersion',1);
  requireWhen(event.version === input.expectedVersion,409,'EVENT_VERSION_CHANGED',{version:event.version});
  requireWhen(phase(event,at) !== 'closed',409,'EVENT_CLOSED');
  const windowMs = serial(input.windowMs,'windowMs',1000,MAX_WINDOW_MS);
  const until = at + windowMs;
  db.write('UPDATE events SET recovery_until=?,version=version+1 WHERE id=?',until,id);
  writeEvent(db,at,actor.name,'event.recovery_opened',id,id,{until,windowMs});
  return eventView(getEvent(db,id),at);
}

export function recoveryOf(db,checkout) {
  const row = db.one('SELECT * FROM recoveries WHERE checkout=?',checkout);
  return row ? {
    kind:row.kind,reference:row.processor_reference,recordedAt:row.recorded_at,
    evidenceExpires:row.evidence_expires,basis:'processor_evidence'
  } : null;
}

function evidenceClaims(raw) {
  try {
    record(raw,['event','checkout','request','kind','reference','issuedAt','expiresAt']);
    return {
      event:key(raw.event,'event'),checkout:hex(raw.checkout,'checkout'),
      request:key(raw.request,'request'),
      kind:choice(raw.kind,['accepted','declined','not_received'],'kind'),
      reference:key(raw.reference,'reference'),
      issuedAt:serial(raw.issuedAt,'issuedAt'),expiresAt:serial(raw.expiresAt,'expiresAt')
    };
  } catch {
    requireWhen(false,403,'INVALID_EVIDENCE');
  }
}

export function submitEvidence(db,keys,actor,id,checkoutId,input,at) {
  record(input,['evidence']);
  const event = getEvent(db,id);
  const order = loadOrder(db,hex(checkoutId,'checkout'));
  requireWhen(order.event === event.id,404,'CHECKOUT_UNKNOWN');
  requireWhen(event.recovery_until !== null && at < event.recovery_until,409,'RECOVERY_WINDOW_CLOSED');
  requireWhen(keys.processorKey !== null,503,'RECOVERY_UNAVAILABLE');
  const claims = evidenceClaims(unseal(keys.processorKey,'evidence',input.evidence,'INVALID_EVIDENCE'));
  requireWhen(claims.event === event.id && claims.checkout === order.id && claims.request === order.request,
    403,'EVIDENCE_SCOPE_MISMATCH');
  requireWhen(claims.expiresAt > claims.issuedAt && claims.expiresAt-claims.issuedAt <= MAX_EVIDENCE_MS,
    403,'INVALID_EVIDENCE');
  requireWhen(claims.issuedAt <= at,403,'EVIDENCE_NOT_YET_VALID');
  requireWhen(at < claims.expiresAt,410,'EVIDENCE_EXPIRED');
  const outcome = db.one('SELECT * FROM outcomes WHERE checkout=?',order.id);
  if (outcome) {
    requireWhen(outcome.outcome === claims.kind && same(outcome.processor_reference,claims.reference),
      409,'CHECKOUT_RESULT_CONFLICT');
    return { id:order.id,status:order.status,recovery:recoveryOf(db,order.id),repeated:true };
  }
  const existing = db.one('SELECT * FROM recoveries WHERE checkout=?',order.id);
  if (existing) {
    requireWhen(existing.kind === claims.kind,409,'CHECKOUT_RESULT_CONFLICT');
    return { id:order.id,status:order.status,recovery:recoveryOf(db,order.id),repeated:true };
  }
  requireWhen(order.status === 'pending' || order.status === 'assigned',409,'CHECKOUT_NOT_RECOVERABLE');
  const permit = db.one('SELECT turn FROM allowances WHERE id=?',order.allowance);
  if (claims.kind === 'not_received') {
    db.write("UPDATE checkouts SET status='voided' WHERE id=?",order.id);
    db.write("UPDATE queue SET status='done',exit_reason='no_effect' WHERE turn=?",permit.turn);
  } else {
    requireWhen(order.status === 'assigned',409,'EVIDENCE_STATE_CONFLICT');
    requireWhen(!db.one('SELECT 1 FROM outcomes WHERE processor_reference=?',claims.reference),
      409,'PROCESSOR_REFERENCE_USED');
    const fingerprint = mac(db.master,'completion',
      {id:order.id,worker:order.worker,result:claims.kind,referenceId:claims.reference});
    db.write('INSERT INTO outcomes VALUES (?,?,?,?,?,?)',
      order.id,order.worker,claims.kind,claims.reference,fingerprint,at);
    db.write('UPDATE checkouts SET status=? WHERE id=?',claims.kind,order.id);
    db.write("UPDATE queue SET status='done',exit_reason=? WHERE turn=?",claims.kind,permit.turn);
  }
  db.write('INSERT INTO recoveries VALUES (?,?,?,?,?,?,?)',
    order.id,claims.kind,claims.reference,sha(input.evidence),claims.expiresAt,actor.name,at);
  writeEvent(db,at,actor.name,'checkout.recovered',event.id,order.id,
    {kind:claims.kind,reference:claims.reference,evidenceExpires:claims.expiresAt});
  return { id:order.id,status:loadOrder(db,order.id).status,recovery:recoveryOf(db,order.id),repeated:false };
}
