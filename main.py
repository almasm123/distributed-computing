"""
main.py
Simple simulation of Chandy-Misra-Haas distributed deadlock detection (probe algorithm).
Author: (your name)
"""

from collections import deque, defaultdict, namedtuple
from typing import List, Dict, Tuple, Set

# Probe tuple (initiator, sender, receiver)
Probe = namedtuple("Probe", ["initiator", "sender", "receiver"])

class Process:
    def __init__(self, pid: int):
        self.pid = pid
        # which resources (or simply which processes) this process currently holds
        # for simplicity, we model resources by the owner process id(s) directly
        self.holding: Set[int] = set()   # e.g., holds resources used by others (not strictly needed for probe)
        # which process(es) this process is waiting for (i.e., waiting for resources held by these pids)
        self.waiting_for: Set[int] = set()
        # blocked means the process is currently waiting (True) or not (False)
        self.blocked = False

    def wait_for(self, pids: List[int]):
        self.waiting_for = set(pids)
        self.blocked = len(self.waiting_for) > 0

    def release_wait(self):
        self.waiting_for.clear()
        self.blocked = False

    def __repr__(self):
        return f"P{self.pid}(holds={sorted(self.holding)}, waits={sorted(self.waiting_for)})"

class ChandyMisraHaasDetector:
    def __init__(self, processes: Dict[int, Process]):
        self.processes = processes
        # queue of probes to process
        self.queue: deque[Probe] = deque()
        # seen probes to suppress duplicates
        self.seen: Set[Tuple[int,int,int]] = set()
        # store probes per initiator to help reconstruct cycle
        self.probes_by_initiator: Dict[int, List[Probe]] = defaultdict(list)

    def send_probe(self, probe: Probe):
        key = (probe.initiator, probe.sender, probe.receiver)
        if key in self.seen:
            return
        self.seen.add(key)
        self.probes_by_initiator[probe.initiator].append(probe)
        self.queue.append(probe)
        # debug
        # print(f"ENQUEUE probe {probe}")

    def start_detection_for(self, initiator_pid: int):
        """Called when a process initiates detection (it is blocked waiting for holders)."""
        initiator = self.processes[initiator_pid]
        # if not blocked, nothing to do
        if not initiator.blocked:
            return None

        # send initial probes (initiator -> each holder it waits for)
        for holder in initiator.waiting_for:
            p = Probe(initiator=initiator_pid, sender=initiator_pid, receiver=holder)
            self.send_probe(p)

        # process queue
        while self.queue:
            probe = self.queue.popleft()
            # delivering probe to receiver
            initiator_id, sender_id, receiver_id = probe
            # debug
            # print(f"DEQUEUE {probe}")
            if receiver_id == initiator_id:
                # deadlock detected for initiator
                cycle = self._reconstruct_cycle(initiator_id)
                return {"deadlock": True, "initiator": initiator_id, "cycle": cycle}
            receiver = self.processes.get(receiver_id)
            if receiver is None:
                # nonexistent process: ignore
                continue
            # if receiver is not blocked -> probe is dropped
            if not receiver.blocked:
                continue
            # otherwise forward probe to holders that receiver is waiting for
            for holder in receiver.waiting_for:
                new_probe = Probe(initiator=initiator_id, sender=receiver_id, receiver=holder)
                self.send_probe(new_probe)

        # if queue exhausted and no probe returned to initiator => no deadlock for this initiator
        return {"deadlock": False, "initiator": initiator_id}

    def _reconstruct_cycle(self, initiator_id: int) -> List[int]:
        """
        Try to reconstruct cycle from probes_by_initiator[initiator_id].
        We'll form a directed graph sender -> receiver from probes and find a cycle reachable to initiator.
        This is a best-effort reconstruction.
        """
        probes = self.probes_by_initiator.get(initiator_id, [])
        graph = defaultdict(set)
        for p in probes:
            graph[p.sender].add(p.receiver)

        # simple cycle detection starting from initiator
        path = []
        visited = set()
        found = []

        def dfs(u):
            if found:
                return
            visited.add(u)
            path.append(u)
            for v in graph.get(u, []):
                if v in path:
                    # cycle found, record the cycle segment
                    idx = path.index(v)
                    found.extend(path[idx:] + [v])  # end repeated for clarity
                    return
                if v not in visited:
                    dfs(v)
                    if found:
                        return
            path.pop()

        dfs(initiator_id)
        # If nothing found, fallback: return nodes that were part of probes
        if not found:
            nodes = set()
            for p in probes:
                nodes.add(p.sender)
                nodes.add(p.receiver)
            return sorted(nodes)
        # remove duplicate trailing node for neatness (e.g., [a,b,c,a] -> [a,b,c])
        if len(found) >= 2 and found[0] == found[-1]:
            found = found[:-1]
        return found

# Example scenarios and runner
def scenario_deadlock():
    # Example: P1 waits for P2, P2 waits for P3, P3 waits for P1 -> cycle
    procs = {i: Process(i) for i in (1,2,3)}
    procs[1].wait_for([2])
    procs[2].wait_for([3])
    procs[3].wait_for([1])

    detector = ChandyMisraHaasDetector(procs)
    res = detector.start_detection_for(1)
    print("Scenario deadlock result:", res)
    print("Processes:", procs)

def scenario_no_deadlock():
    # Example: P1 waits for P2, P2 is not waiting -> no deadlock
    procs = {i: Process(i) for i in (1,2,3)}
    procs[1].wait_for([2])
    procs[2].release_wait()   # not blocked
    procs[3].release_wait()

    detector = ChandyMisraHaasDetector(procs)
    res = detector.start_detection_for(1)
    print("Scenario no deadlock result:", res)
    print("Processes:", procs)

def scenario_complex():
    # More complex: P1 -> P2, P2 -> P4, P4 -> P2 (cycle between 2 and 4), P3 -> P4
    procs = {i: Process(i) for i in range(1,6)}
    procs[1].wait_for([2])
    procs[2].wait_for([4])
    procs[3].wait_for([4])
    procs[4].wait_for([2])  # 2 <-> 4 cycle
    # P5 idle
    detector = ChandyMisraHaasDetector(procs)
    # start detection initiated by P1: it will discover if P1 is part of deadlock (it isn't directly,
    # because the cycle is between 2 and 4 and P1 waits for 2 which is in cycle - but the probe
    # from initiator 1 will eventually return to 1 only if 1 is in the cycle reachable back to 1)
    res = detector.start_detection_for(1)
    print("Complex scenario (initiated by P1):", res)
    # We can also start detection at P2
    detector2 = ChandyMisraHaasDetector(procs)
    res2 = detector2.start_detection_for(2)
    print("Complex scenario (initiated by P2):", res2)

if __name__ == "__main__":
    print("Running sample scenarios...\n")
    scenario_deadlock()
    print("\n---\n")
    scenario_no_deadlock()
    print("\n---\n")
    scenario_complex()
