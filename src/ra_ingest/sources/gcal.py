"""RA source that fetches events from a Google Calendar.

Uses zmsclient.tools.grant.gcal.get_events as a library to do the actual
fetch, then converts events into our internal Observation type.

Event summaries from some facilities (e.g. HCRO Transmission) include
frequency info in a labeled multi-line format:

    Activity Title: HCRO Transmission
    Start Date: 04/14/2026
    Start Time: 10:00
    End Date: 04/14/2026
    End Time: 16:00
    Center Frequency: 915 (MHz)
    Bandwidth: 26 MHz

When present, we extract Center Frequency + Bandwidth and derive a
min/max range. Events with no parseable frequency are skipped -- a grant
must protect a real band, so we do not invent one from defaults.

With spectrum names set (RA_INGEST_GCAL_SPECTRUMS), the text is ignored:
every event claims each of those spectrums, one claim per spectrum.

All-day events are skipped either way: they are mostly notes, and their
dates have no timezone, so they would block the wrong hours.
"""

from __future__ import annotations

import datetime
import logging
import re
from re import Pattern

from zmsclient.tools.grant.gcal import get_events
from zmsclient.zmc.v1.models import Spectrum

from ..spectrum_picker import SpectrumPicker, select_spectrums
from .protocol import Observation, SourceFetchError

LOG = logging.getLogger(__name__)

_CENTER_FREQ_RE = re.compile(
    r"Center Frequency:\s*(\d+(?:\.\d+)?)\s*\(?\s*MHz\s*\)?", re.IGNORECASE
)
_BANDWIDTH_RE = re.compile(r"Bandwidth:\s*(\d+(?:\.\d+)?)\s*MHz", re.IGNORECASE)
# The "Activity Title:" value is terminated by the next labeled field rather
# than a delimiter -- some facilities pack every field onto one run-on line
# (e.g. "HCRO TransmissionStart Date: ..."), so a greedy match would swallow
# the whole blob. Capture lazily and stop at the next known label (or end).
_ACTIVITY_TITLE_RE = re.compile(
    r"Activity Title:\s*(.+?)\s*"
    r"(?=Start Date:|Start Time:|End Date:|End Time:|Center Frequency:|Bandwidth:|$)",
    re.IGNORECASE | re.DOTALL,
)


class GcalSource:
    """Fetches Google Calendar events and converts them to Observations."""

    def __init__(
        self,
        source_type: str,
        source_name: str,
        calendar_id: str,
        calendar_token: str,
        lookahead_days: int = 28,
        ext_id_prefix: str = "gcal-",
        priority: int = 900,
        filter_exc: list[Pattern] | None = None,
        filter_inc: list[Pattern] | None = None,
        spectrum_names: list[str] | None = None,
        picker: SpectrumPicker | None = None,
    ) -> None:
        self._source_type = source_type
        self._source_name = source_name
        self._calendar_id = calendar_id
        self._calendar_token = calendar_token
        self._lookahead_days = lookahead_days
        self._ext_id_prefix = ext_id_prefix
        self._priority = priority
        self._filter_exc = filter_exc or []
        self._filter_inc = filter_inc or []
        # Spectrums every event claims, found by name in the picker the
        # reconciler refreshes each cycle. None: the band in each event's text.
        self._spectrum_names = spectrum_names or []
        self._picker = picker
        if self._spectrum_names and picker is None:
            raise ValueError("spectrum_names needs a picker")

    @property
    def source_type(self) -> str:
        return self._source_type

    @property
    def source_name(self) -> str:
        return self._source_name

    @property
    def ext_id_prefix(self) -> str:
        return self._ext_id_prefix

    @property
    def protect_started(self) -> bool:
        return False  # Calendar edits are authoritative; guard on grant end.

    @property
    def writes_observations(self) -> bool:
        return False  # No sky-pointing metadata -> grant only, no RAObservation.

    @property
    def priority(self) -> int:
        return self._priority

    @property
    def correlate_repushes(self) -> bool:
        return False  # Calendar event ids are stable.

    @property
    def claim_lookback(self) -> datetime.timedelta | None:
        return None  # Events are claimed as soon as they appear, often weeks ahead.

    def fetch_observations(self) -> list[Observation]:
        """Fetch future events from gcal and return them as Observations."""
        now = datetime.datetime.now(datetime.UTC).replace(microsecond=0)
        end = now + datetime.timedelta(days=self._lookahead_days)
        try:
            events = get_events(
                self._calendar_id,
                self._calendar_token,
                now,
                end,
                self._filter_exc,
                self._filter_inc,
            )
        except SystemExit as e:
            # zmsclient.tools.grant.gcal.get_events sys.exit()s on non-200.
            # Convert to a recoverable error so the reconciler can skip
            # this cycle's half instead of treating "no events" as truth.
            LOG.error("Calendar API returned non-200: %s", e)
            raise SourceFetchError(f"gcal API error: {e}") from e
        except Exception as e:
            LOG.exception("Failed to fetch gcal events")
            raise SourceFetchError(f"gcal fetch failed: {e}") from e

        spectrums = self._claimed_spectrums()
        observations: list[Observation] = []
        for event in events:
            try:
                if spectrums:
                    observations += _event_to_claims(
                        event, self._ext_id_prefix, spectrums
                    )
                else:
                    obs = _event_to_observation(event, self._ext_id_prefix)
                    if obs is not None:
                        observations.append(obs)
            except Exception:
                LOG.exception("Failed to convert gcal event %s", event.get("id", "?"))

        LOG.info("Fetched %d gcal observations", len(observations))
        return observations

    def _claimed_spectrums(self) -> list[Spectrum]:
        """The spectrums every event claims, or [] to use each event's band.

        Raises SourceFetchError when none of the named spectrums is on the
        element (e.g. the spectrum list failed to load), so the reconciler
        keeps the current claims instead of deleting them all.
        """
        if not self._spectrum_names:
            return []
        spectrums = []
        for spectrum in select_spectrums(self._picker.spectrums, self._spectrum_names):
            if _span(spectrum) is None:
                LOG.error(
                    "Spectrum %s has no frequency range; not claiming it", spectrum.name
                )
            else:
                spectrums.append(spectrum)
        if not spectrums:
            raise SourceFetchError(
                f"none of the calendar's spectrums {self._spectrum_names} "
                "are on the element"
            )
        return spectrums


def _event_window(event: dict) -> tuple[datetime.datetime, datetime.datetime] | None:
    """The event's start and end, or None for an all-day event or one with no
    times.

    get_events gives timed events timezone-aware datetimes, and turns an
    all-day event's dates into naive midnights, so a time with no timezone
    (or a plain date) means all-day.
    """
    start = event.get("startDateTime")
    end = event.get("endDateTime")
    for t in (start, end):
        if not isinstance(t, datetime.datetime) or t.tzinfo is None:
            return None
    return start, end


def _event_name(event: dict, event_id: str) -> str:
    """The "Activity Title:" value if there is one, else the summary's first
    line, else the event id."""
    summary = event.get("summary") or ""
    m = _ACTIVITY_TITLE_RE.search(summary)
    if m:
        return m.group(1).strip()
    return summary.split("\n", 1)[0].strip() if summary else event_id


def _span(spectrum: Spectrum) -> tuple[int, int] | None:
    """The spectrum's lowest to highest frequency over its constraints, or
    None if it has none."""
    ranges = [
        (c.min_freq, c.max_freq)
        for sc in (
            spectrum.constraints if isinstance(spectrum.constraints, list) else []
        )
        if (c := getattr(sc, "constraint", None)) is not None
        and c.min_freq is not None
        and c.max_freq is not None
    ]
    if not ranges:
        return None
    return min(r[0] for r in ranges), max(r[1] for r in ranges)


def _event_to_claims(
    event: dict,
    ext_id_prefix: str,
    spectrums: list[Spectrum],
) -> list[Observation]:
    """One Observation per spectrum for a gcal event, whatever its text says.
    [] for an all-day event or one with no id or times."""
    event_id = event.get("id")
    if not event_id:
        return []
    window = _event_window(event)
    if window is None:
        LOG.info("Skipping gcal event %s: all-day or no times", event_id)
        return []
    start, end = window
    name = _event_name(event, event_id)
    description = event.get("description") or event.get("summary") or ""
    claims = []
    for spectrum in spectrums:
        span = _span(spectrum)
        if span is None:
            continue
        claims.append(
            Observation(
                ext_id=f"{ext_id_prefix}{event_id}-{spectrum.name.replace(' ', '-')}",
                name=f"{name} ({spectrum.name})",
                start=start,
                end=end,
                min_freq_hz=span[0],
                max_freq_hz=span[1],
                description=description,
                spectrum_id=str(spectrum.id),
            )
        )
    return claims


def _event_to_observation(
    event: dict,
    ext_id_prefix: str,
) -> Observation | None:
    """Convert a gcal event dict into an Observation on the band its text
    names, or None to skip it."""
    event_id = event.get("id")
    if not event_id:
        return None

    window = _event_window(event)
    if window is None:
        LOG.info("Skipping gcal event %s: all-day or no times", event_id)
        return None
    start, end = window

    summary = event.get("summary") or ""
    description = event.get("description") or ""
    name = _event_name(event, event_id)

    # Frequency: title (summary) first, then the description. No default -- an
    # event with no parseable band cannot mint a meaningful grant, so skip it.
    freq = _parse_freq(summary) or _parse_freq(description)
    if freq is None:
        LOG.info("Skipping gcal event %s: no parseable frequency", event_id)
        return None
    min_freq_hz, max_freq_hz = freq

    return Observation(
        ext_id=f"{ext_id_prefix}{event_id}",
        name=name,
        start=start,
        end=end,
        min_freq_hz=min_freq_hz,
        max_freq_hz=max_freq_hz,
        description=description or summary,
    )


def _parse_freq(text: str) -> tuple[int, int] | None:
    """Extract (min_hz, max_hz) from center freq + bandwidth in text, or None.

    Matches patterns like:
      Center Frequency: 915 (MHz)
      Bandwidth: 26 MHz
    """
    cf = _CENTER_FREQ_RE.search(text)
    bw = _BANDWIDTH_RE.search(text)
    if cf and bw:
        cf_mhz = float(cf.group(1))
        bw_mhz = float(bw.group(1))
        min_mhz = cf_mhz - bw_mhz / 2
        max_mhz = cf_mhz + bw_mhz / 2
        return int(min_mhz * 1_000_000), int(max_mhz * 1_000_000)
    return None
