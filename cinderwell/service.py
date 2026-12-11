from threading import Lock
from uuid import uuid4

from cinderwell.control.generations import Editions
from cinderwell.control.journal import Journal
from cinderwell.control.policy import Policy
from cinderwell.faults import Refusal
from cinderwell.store.credits import Credits
from cinderwell.store.names import Names
from cinderwell.store.readers import Readers
from cinderwell.store.reaper import Reaper
from cinderwell.store.tickets import Tickets
from cinderwell.store.volume import Disk
from cinderwell.store.writers import Writers


class Spool:
    def __init__(self, root):
        self.lock = Lock()
        self.instance = uuid4().hex
        self.editions = Editions()
        self.events = Journal()
        self.credits = Credits()
        self.names = Names()
        self.retired = {}
        self.disk = Disk(root)
        self.writers = Writers(self)
        self.tickets = Tickets(self)
        self.readers = Readers(self)
        self.reaper = Reaper(self)
        self.reaper.worker.start()

    def close(self):
        self.reaper.close()
        self.disk.close()

    def detach(self, slot, event):
        self.names.detach(slot)
        self.retired[slot.id] = slot
        if event:
            self.events.add(event, id=slot.id, name=slot.name)
        return slot.public()

    def retire(self, name, identity):
        with self.lock:
            slot = self.names.named(name)
            if slot.id != identity:
                raise Refusal(409, 'slot_changed', '该名字已对应另一槽身份。')
            return self.detach(slot, 'slot_retired')

    def retire_many(self, entries):
        """Validate the whole batch first, then detach every name atomically."""
        with self.lock:
            planned = []
            for name, identity in entries:
                slot = self.names.named(name)
                if slot.id != identity:
                    raise Refusal(409, 'slot_changed', '该名字已对应另一槽身份。')
                planned.append(slot)
            retired = [self.detach(slot, None) for slot in planned]
            self.events.add('slots_retired', count=len(retired),
                            ids=[slot['id'] for slot in retired])
            return {'retired': retired, 'count': len(retired)}

    def policy(self):
        with self.lock:
            return self.editions.current.public()

    def change(self, expected, values=None, *, restore=False):
        proposed = None if restore else Policy.parse(values)
        with self.lock:
            edition = self.editions.update(expected, proposed)
            self.events.add('policy_restored' if restore else 'policy_published', edition=edition.number)
            self.reaper.changed.set()
            return edition.public()
