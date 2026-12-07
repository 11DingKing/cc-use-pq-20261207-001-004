import { key,present,record,requireWhen } from '../protocol/input.js';
import { actorName,scopeAttendee } from '../protocol/identity.js';
import { reference } from '../protocol/seals.js';
import { bindPermit } from '../admission/permits.js';
import { writeEvent } from '../persistence/journal.js';

export function loadOrder(db,id) {
  return present(db.one('SELECT * FROM checkouts WHERE id=?',id),'CHECKOUT_UNKNOWN');
}

function resolution(db,row) {
  if (row.status === 'pending') return { state:'waiting',basis:'awaiting_claim' };
  if (row.status === 'assigned') {
    return { state:'waiting',basis:'awaiting_worker',reviewAfter:row.worker_deadline };
  }
  const recovery = db.one('SELECT kind,recorded_at,evidence_expires FROM recoveries WHERE checkout=?',row.id);
  if (row.status === 'voided') {
    return { state:'ended',basis:'processor_evidence',kind:'not_received',
      recordedAt:recovery.recorded_at,evidenceExpires:recovery.evidence_expires };
  }
  const outcome = db.one('SELECT recorded_at FROM outcomes WHERE checkout=?',row.id);
  return { state:'ended',basis:recovery ? 'processor_evidence' : 'worker_report',
    kind:row.status,recordedAt:outcome.recorded_at };
}

export function attendeeOrder(db,row) {
  return { id:row.id,event:row.event,request:row.request,createdAt:row.created_at,
    status:row.status,resolution:resolution(db,row) };
}

export function startCheckout(db,actor,event,input,at) {
  record(input,['permit','request']);
  const request = key(input.request,'request');
  const allowance = bindPermit(db,actor,event,input.permit);
  const existing = db.one('SELECT * FROM checkouts WHERE allowance=?',allowance.id);
  if (existing) {
    requireWhen(existing.request === request,409,'PERMIT_ALREADY_USED');
    return {...attendeeOrder(db,existing),repeated:true};
  }
  requireWhen(allowance.kind === 'offered' && allowance.deadline > at,410,'PERMIT_INACTIVE');
  requireWhen(!db.one('SELECT 1 FROM checkouts WHERE event=? AND request=?',event,request),409,'REQUEST_ALREADY_USED');
  const id = reference();
  db.write(`INSERT INTO checkouts(id,allowance,event,request,created_at,status)
    VALUES (?,?,?,?,?,'pending')`,id,allowance.id,event,request,at);
  db.write("UPDATE allowances SET kind='used' WHERE id=?",allowance.id);
  db.write("UPDATE queue SET status='processing' WHERE turn=?",allowance.turn);
  writeEvent(db,at,actorName(actor),'checkout.started',event,id,{turn:allowance.turn});
  return {...attendeeOrder(db,loadOrder(db,id)),repeated:false};
}

export function orderStatus(db,actor,event,id) {
  scopeAttendee(actor,event);
  const row = loadOrder(db,id);
  const owner = db.one(`SELECT q.subject FROM queue q JOIN allowances a ON a.turn=q.turn
    WHERE a.id=?`,row.allowance);
  requireWhen(row.event === event && owner.subject === actor.subject,404,'CHECKOUT_UNKNOWN');
  return attendeeOrder(db,row);
}
