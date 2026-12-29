"""Names, versions and proposed defaults of the streaming path."""

SCHEMA_VERSION = 1
METRIC_VERSION = "stream_v1"

INCREMENTAL = "incremental"  # path A
SIMULATION = "simulation"  # path B
TOPICS = {
    INCREMENTAL: "wwdm.events.incremental.v1",
    SIMULATION: "wwdm.events.simulation.v1",
}

MATCH_END = "MatchEnd"
STREAM_COMPLETE = "StreamComplete"
CONTROLS = (MATCH_END, STREAM_COMPLETE)

# Gameplay seconds. Proposed in docs/architecture/streaming.md, not calibrated.
WINDOW_S = 60

# How to count players after a death. NO_REVIVAL assumes that a killed player
# stays out; None means that the rule is not known, so alive is unknown.
NO_REVIVAL = "no_revival_v1"
REVIVAL_RULES = (NO_REVIVAL, None)

OPEN = "open"
COMPLETE = "complete"
INCOMPLETE = "incomplete"
UNKNOWN = "unknown"


class StreamError(Exception):
    """The stream cannot run with this configuration or ledger."""


class Invalid(Exception):
    """A record belongs in quarantine. Holds a code, never source content."""

    def __init__(self, reason):
        super().__init__(reason)
        self.reason = reason
