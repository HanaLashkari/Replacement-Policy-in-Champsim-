from threading import current_thread , Condition , Lock , Thread

class MySemaphore:
    """
    A counting semaphore.
    """
    def __init__(self, initial=1):
        self.count = initial
        self.lock = Lock()
        self.condition = Condition(self.lock)

    def acquire(self):
        """P operation"""
        with self.condition:
            while self.count <= 0:
                self.condition.wait()
            self.count = self.count - 1

    def release(self):
        """V operation"""
        with self.condition:
            self.count = self.count + 1
            self.condition.notify()

class MyPriorityMutex:
    """
    A Mutex that implements the Priority Inheritance Protocol (PIP).
    """
    def __init__(self, logger=None):
        self.owner = None
        self.logger = logger
        self.waitings = []
        self.lock = Lock()
        self.condition = Condition(self.lock)

    def acquire(self):
        """
        Acquire the lock.
        """
        curr = current_thread()
        with self.condition:
            if self.owner is None:
                self.owner = curr
                return
            
            if curr.priority > self.owner.priority:
                self.owner.boost_priority(curr.priority)
                self.logger.log_event("PIP-BOOST" , self.owner.name , f"Inherited priority from {curr.name}")
            
            self.waitings.append(curr)
            while self.owner is not None:
                self.condition.wait()
            self.owner = curr

    def release(self):
        """
        Release the lock.
        """
        curr = current_thread()
        with self.condition:
            if curr == self.owner:
                if curr.effective_priority != curr.base_priority:
                    curr.restore_priority()
            self.owner = None
            self.condition.notify_all()

class MyBarrier:
    """
    A synchronization barrier.
    """
    def __init__(self, count):
        self.threshold = count
        self.threads = 0
        self.lock = Lock()
        self.condition = Condition(self.lock)

    def wait(self):
        with self.condition:
            self.threads = self.threads + 1
            if self.threads < self.threshold:
                self.condition.wait()
            else:
                self.threads = 0
                self.condition.notify_all()