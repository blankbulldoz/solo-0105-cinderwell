import { bind } from './actions.js';
import { request } from './client.js';
import { bindReceipts } from './receipts.js';
import { connection, journal, meters, policyForm, processSample, selection, slots } from './paint.js';

const state = { status: null, ticket: null, selected: null, editEdition: null };
let pending;

function paintSlots() {
  const list = state.status.slots;
  slots(list, state.selected, (identity) => {
    state.selected = identity;
    paintSlots();
  });
  selection(list.find((slot) => slot.id === state.selected), state.ticket);
}

async function loadPolicy(provided) {
  const result = provided ?? await request('policy');
  state.editEdition = result.edition;
  policyForm(result);
}

function refresh() {
  if (pending) return pending;
  pending = Promise.all([request('status'), request('process'), request('events')])
    .then(async ([status, process, events]) => {
      if (state.status && state.status.instance !== status.instance) {
        state.ticket = null;
        state.selected = null;
        state.editEdition = null;
      }
      state.status = status;
      if (state.editEdition === null) await loadPolicy(status.policy);
      connection(true);
      meters(status, process);
      processSample(process);
      paintSlots();
      journal(events);
    }).catch(() => connection(false)).finally(() => { pending = undefined; });
  return pending;
}

bind(state, refresh, loadPolicy);
bindReceipts();
refresh();
setInterval(refresh, 1400);
