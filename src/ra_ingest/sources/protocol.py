from __future__ import annotations

import datetime
from dataclasses import dataclass
from typing import Protocol


class SourceFetchError(Exception):
    """Raised by a RASource when it could not retrieve the desired state.

    Distinct from an empty result. A reconciler that sees this MUST NOT
    treat the desired state as empty -- doing so would soft-delete every
    future record in ZMS during a source outage.
    """


@dataclass(frozen=True)
class ObsTarget:
    """Sky-pointing + site metadata for a single observation.

    Only sources that produce per-pointing RA observations (ODS, future
    TardyS4-shaped inputs) populate this. Calendar-source observations
    leave it unset.
    """

    site_id: str = ""
    site_lat: float = 0.0
    site_lon: float = 0.0
    site_elevation: float = 0.0
    source_id: str = ""
    ra_j2000_deg: float = 0.0
    dec_j2000_deg: float = 0.0
    slew_sec: float = 1.0
    corr_int_sec: float = 1.0
    trk_rate_ra: float | None = None
    trk_rate_dec: float | None = None
    subarray: int = 0
    dish_diameter_m: float | None = None


@dataclass(frozen=True)
class Observation:
    """A scheduled RA observation from an external source.

    Core fields are common to every source. `target` is populated only by
    sources that carry sky-pointing info (ODS); calendar events leave it None.
    """

    ext_id: str
    name: str
    start: datetime.datetime
    end: datetime.datetime
    min_freq_hz: int
    max_freq_hz: int

    description: str = ""
    target: ObsTarget | None = None
    # The spectrum to claim, by id; None picks one that covers the band
    spectrum_id: str | None = None


class RASource(Protocol):
    """Interface that each RA data source implements.

    Beyond fetching observations, a source declares five reconcile policies:
    how its grants are scoped (`ext_id_prefix`), when a live grant is protected
    from teardown (`protect_started`), whether it records an RAObservation in
    zms-ra (`writes_observations`), which source wins a spectrum conflict
    (`priority`), whether a re-published record should be matched to the
    claim it replaces (`correlate_repushes`), and how far back to look for its
    claims (`claim_lookback`).
    """

    @property
    def source_type(self) -> str:
        """The source type identifier, e.g. 'ra-ods'."""
        ...

    @property
    def source_name(self) -> str:
        """The facility identifier, e.g. 'hcro'."""
        ...

    @property
    def ext_id_prefix(self) -> str:
        """Prefix scoping this source's claims/RAObservation rows, e.g. 'gcal-'.

        Must be unique per source: the reconciler treats any claim under this
        prefix that the source no longer lists as vanished, so two sources
        sharing a prefix would delete each other's records.
        """
        ...

    @property
    def protect_started(self) -> bool:
        """Teardown guard. True: a claim is protected once it has STARTED
        (the source flaps; absence is not a cancel -- ODS). False: protected
        only once it has ENDED (the source is authoritative; active edits take
        effect -- gcal)."""
        ...

    @property
    def writes_observations(self) -> bool:
        """True if this source also records an RAObservation in zms-ra
        (sources with sky-pointing metadata -- ODS). False mints a grant only."""
        ...

    @property
    def priority(self) -> int:
        """Grant priority (-1023..1023). Decides who wins when two grants
        overlap in time AND frequency on the same spectrum: the lower-priority
        grant is held Pending while the higher one is active, then reactivated
        when it ends. Irrelevant when bands don't overlap.

        ZMC honours this because ra-ingest creates claims; non-claim grants are
        scheduled at their policy's priority instead.
        """
        ...

    @property
    def correlate_repushes(self) -> bool:
        """True if the source has no stable record id, so a re-published
        record (same observation, window slid) arrives under a new ext_id.
        The reconciler then matches it to the existing claim instead of minting
        a duplicate (ODS). False when ext_ids are stable (gcal)."""
        ...

    @property
    def claim_lookback(self) -> datetime.timedelta | None:
        """Only consider claims created within this window. Past claims are
        never deleted, so without a bound every poll lists all of them. Must
        cover the longest a claim can be created ahead of its end. None
        considers every claim (gcal, whose events are claimed weeks ahead)."""
        ...

    def fetch_observations(self) -> list[Observation]:
        """Fetch current observations from this source.

        Returns all observations that should currently exist in zms-ra.
        Past/expired observations should not be returned.
        """
        ...
