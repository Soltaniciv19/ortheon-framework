"""Public failure categories; persisted failures contain categories, never payloads."""

from ortheon.core.contracts.run import FailureCode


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
    """The store could not open, read, or commit an authoritative record."""


class RevisionConflict(PersistenceError):
    """The expected revision no longer matches the stored run."""


class RunNotFound(PersistenceError):
    """The requested run is not present in this store."""


class LeaseLostError(PersistenceError):
    """The worker no longer holds the current unexpired lease for the run."""


class StoreOwnershipError(PersistenceError):
    """Another connection holds the SQLite database lock."""


class RecoveryError(OrtheonError):
    """The requested checkpoint cannot be resumed."""


class UncertainEffectError(RecoveryError):
    """An interrupted external effect requires reconciliation before replay."""


class RuntimeClosedError(OrtheonError):
    """A closed runtime cannot accept new runs."""


class NodeTimeoutError(OrtheonError):
    """A handler exceeded its configured cooperative execution deadline."""


class AgentExecutionError(OrtheonError):
    """A classified model, context, or tool failure."""

    def __init__(self, code: FailureCode, message: str) -> None:
        self.code = code
        super().__init__(message)


class RunExecutionError(OrtheonError):
    """Execution failed after a committed failure; inspect the run for evidence."""

    def __init__(self, run_id: str, node_id: str, code: str) -> None:
        self.run_id = run_id
        self.node_id = node_id
        self.code = code
        super().__init__(f"Run {run_id}, node {node_id}: {code}")
