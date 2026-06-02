from threading import Condition , Lock , Thread
import time
from primitives_bare import MyPriorityMutex

class ResourceManager:
    def __init__(self, total_resources, logger):
        self.total = list(total_resources)
        self.available = list(total_resources)
        self.logger = logger
        
        self.max_claim = {} 
        self.allocation = {}
        self.need = {}
        self.lock = MyPriorityMutex(self.logger)

    def register_process(self, pid, max_claim_vector):
        """
        Register a new process and its maximum claim.
        """
        self.lock.acquire()
        self.max_claim[pid] = list(max_claim_vector)
        l = len(max_claim_vector)
        self.allocation[pid] = [0]*l
        self.need[pid] = self.max_claim[pid]
        self.logger.log_event("REGISTER" , pid , f"REGISTER pid={pid}")
        self.lock.release()

    def request_resources(self, pid, request_vector):
        """
        Request resources. 
        MUST check for Safety (Banker's Algo) before granting.
        Return True if granted, False if denied (unsafe).
        """
        self.lock.acquire()
        try:
            l = len(request_vector)
            for i in range(l):
                if request_vector[i] > self.need[pid][i]:
                    raise RuntimeError("ERROR: Requesti > Needi")
            
            for i in range(l):
                if request_vector[i] > self.available[i]:
                    return False
            
            for i in range(l):
                self.available[i] = self.available[i] - request_vector[i]
                self.allocation[pid][i] = self.allocation[pid][i] + request_vector[i]
                self.need[pid][i] = self.need[pid][i] - request_vector[i]

            if self._can_allocate_safely(pid):
                self.logger.log_event("GRANTED" , pid , f"GRANTED pid={pid}")
                return True
            else:
                for i in range(l):
                    self.available[i] = self.available[i] + request_vector[i]
                    self.allocation[pid][i] = self.allocation[pid][i] - request_vector[i]
                    self.need[pid][i] = self.need[pid][i] + request_vector[i]
                self.logger.log_event("DENIED" , pid , f"DENIED pid={pid}")
                return False
        finally:
            self.lock.release()

    def release_resources(self, pid, release_vector):
        """
        Release resources back to the pool.
        """
        self.lock.acquire()
        for i in range(len(release_vector)):
            self.available[i] = self.available[i] + release_vector[i]
            self.allocation[pid][i] = self.allocation[pid][i] - release_vector[i]
            self.need[pid][i] = self.need[pid][i] + release_vector[i]
        self.logger.log_event("RELEASE" , pid , f"RELEASE pid={pid}")
        self.lock.release()

    def execute_long_kernel_task(self, pid, duration):
        self.lock.acquire()
        self.logger.log_event("ELKT" , pid , "Kernel holding lock")
        time.sleep(duration)
        self.lock.release()

    def _can_allocate_safely(self,pid):
        """
        The Banker's Safety Algorithm.
        """
        work = self.available.copy()
        allocation = {pid: list(self.allocation[pid]).copy() for pid in self.allocation}
        need = {pid: list(self.need[pid]).copy() for pid in self.need}
        finish = {pid: False for pid in self.allocation}
        l = len(work)
        
        while True:
            ok = False
            for pid in allocation:
                if finish[pid]:
                    continue
                if all(need[pid][i] <= work[i] for i in range(l)):
                    for i in range(l):
                        work[i] = work[i] + allocation[pid][i]
                    finish[pid] = True
                    ok = True

            if not ok:
                break

        return all(finish.values())