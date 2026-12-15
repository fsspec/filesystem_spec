import logging
from collections import deque

logger = logging.getLogger("fsspec")


class Transaction:
    """Filesystem transaction write context

    Gathers files for deferred commit or discard, so that several write
    operations can be finalized semi-atomically. This works by having this
    instance as the ``.transaction`` attribute of the given filesystem
    """

    def __init__(self, fs, **kwargs):
        """
        Parameters
        ----------
        fs: FileSystem instance
        """
        self.fs = fs
        self.files = deque()
        self._context_depth = 0
        self._rollback_only = False

    def __enter__(self):
        if self._context_depth == 0:
            if self.fs._intrans:
                raise RuntimeError("Cannot enter a manually started transaction")
            self.start()
        self._context_depth += 1
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Finalize staged writes only when the outermost context exits."""
        if exc_type is not None:
            self._rollback_only = True
        self._context_depth -= 1
        if self._context_depth:
            return
        self.complete(commit=not self._rollback_only)
        if self.fs:
            self.fs._intrans = False
            self.fs._transaction = None
            self.fs = None
        if self._rollback_only and exc_type is None:
            raise RuntimeError(
                "Transaction rolled back because a nested transaction failed"
            )

    def start(self):
        """Start a transaction on this FileSystem"""
        self.files = deque()  # clean up after previous failed completions
        self.fs._intrans = True

    def complete(self, commit=True):
        """Finish transaction: commit or discard all deferred files"""
        f = None
        try:
            while self.files:
                f = self.files.popleft()
                if commit:
                    f.commit()
                else:
                    f.discard()
                f = None
        finally:
            # the file being processed when the error was raised is already
            # off the queue; put it back so its temporary file is cleaned up
            if f is not None:
                self.files.appendleft(f)
            # A failed commit or discard must still end the transaction.
            # Leaving _intrans set would defer every later write on this
            # filesystem into a temporary file that nothing ever commits,
            # and instances are cached, so that would persist process-wide.
            while self.files:
                try:
                    self.files.popleft().discard()
                except Exception:
                    logger.debug("Discarding deferred file failed", exc_info=True)
            self.fs._intrans = False
            self.fs._transaction = None
            self.fs = None


class FileActor:
    def __init__(self):
        self.files = []

    def commit(self):
        for f in self.files:
            f.commit()
        self.files.clear()

    def discard(self):
        for f in self.files:
            f.discard()
        self.files.clear()

    def append(self, f):
        self.files.append(f)


class DaskTransaction(Transaction):
    def __init__(self, fs):
        """
        Parameters
        ----------
        fs: FileSystem instance
        """
        import distributed

        super().__init__(fs)
        client = distributed.default_client()
        self.files = client.submit(FileActor, actor=True).result()

    def start(self):
        # The worker actor owns the deferred files for this transaction.
        self.fs._intrans = True

    def complete(self, commit=True):
        """Finish transaction: commit or discard all deferred files"""
        try:
            if commit:
                self.files.commit().result()
            else:
                self.files.discard().result()
        finally:
            self.fs._intrans = False
            self.fs._transaction = None
            self.fs = None
