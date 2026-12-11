import { bind } from './actions.js';
import { request } from './client.js';
import { connection, journal, meters, policyForm, processSample, selection, slots, trialPanel } from './paint.js';

const state = { status: null, ticket: null, selected: null, editEdition: null, trialId: null };
let pending;
let fast;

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

let trialBusy;

async function pollTrials() {
  clearTimeout(fast);
  if (trialBusy) return trialBusy;
  trialBusy = request('policy/trials').then((listing) => {
    const latest = listing.trials.at(-1) ?? null;
    state.trialId = latest?.id ?? null;
    trialPanel(latest);
    if (latest?.state === 'active' && latest.result.edition !== state.editEdition) return loadPolicy();
    if (latest?.state === 'pending') fast = setTimeout(pollTrials, 120);
  }).catch(() => trialPanel(null)).finally(() => { trialBusy = undefined; });
  return trialBusy;
}

bind(state, refresh, loadPolicy, pollTrials);
refresh();
pollTrials();
setInterval(() => { refresh(); pollTrials(); }, 1400);
