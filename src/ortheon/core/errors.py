"""Public failure categories; persisted failures contain categories, never payloads."""


class OrtheonError(Exception):
    """Base exception for framework errors."""


class GraphValidationError(OrtheonError):
    """The graph cannot be compiled under the supported execution semantics."""


class InputValidationError(OrtheonError):
    """An input does not satisfy its declared schema."""


class OutputValidationError(OrtheonError):
    """A handler output does not satisfy its declared schema."""


class ContractError(OrtheonError):
    """A configured precondition or postcondition did not hold."""


class RoutingError(OrtheonError):
    """A router did not select exactly one declared successor."""


class ValueEncodingError(OrtheonError):
    """A value cannot be represented as a finite JSON snapshot."""


class StateTransitionError(OrtheonError):
    """A proposed transition violates the runtime contract."""


class PersistenceError(OrtheonError):
    """The store could not commit; the runtime does not assume success."""


class RevisionConflict(PersistenceError):
    """The expected revision no longer matches the stored run."""


class RunNotFound(PersistenceError):
    """The requested run is not present in this store."""


class RuntimeClosedError(OrtheonError):
    """A closed runtime cannot accept new runs."""


class NodeTimeoutError(OrtheonError):
    """A handler exceeded its configured cooperative execution deadline."""


class RunExecutionError(OrtheonError):
    """Execution failed after a committed failure; inspect the run for evidence."""

    def __init__(self, run_id: str, node_id: str, code: str) -> None:
        self.run_id = run_id
        self.node_id = node_id
        self.code = code
        super().__init__(f"Run {run_id}, node {node_id}: {code}")
