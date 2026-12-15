// A completed network row still belongs to the Worker. Only host-restored
// history should be decoded locally. A WeakSet retains neither rows nor owners.
const rows=new WeakSet<object>();
export function fromWorker(row:object){rows.add(row);}
export function isWorkerRow(row:object){return rows.has(row);}
