"""Tests for the GcalSource summary parsing + event conversion."""

import datetime
from unittest.mock import MagicMock, patch

import pytest
from zmsclient.zmc.v1.models import Constraint, Spectrum, SpectrumConstraint

from ra_ingest.sources.gcal import (
    GcalSource,
    _event_to_observation,
    _events_to_claims,
    _parse_freq,
)
from ra_ingest.sources.protocol import SourceFetchError

UTC = datetime.UTC
NOW = datetime.datetime(2026, 4, 14, 12, 0, 0, tzinfo=UTC)


def _spectrum(spec_id, name, *ranges):
    s = Spectrum(
        element_id="elem-1",
        name=name,
        url="http://example.com",
        enabled=True,
        starts_at=NOW,
    )
    s.id = spec_id
    s.constraints = [
        SpectrumConstraint(
            constraint=Constraint(
                min_freq=lo, max_freq=hi, max_eirp=0.0, exclusive=False
            )
        )
        for lo, hi in ranges
    ]
    return s


ISM_915 = _spectrum("spec-915", "ISM-915", (902_000_000, 928_000_000))
ISM_2400 = _spectrum("spec-2400", "ISM-2400", (2_400_000_000, 2_483_500_000))
LBAND = _spectrum("spec-l", "ATA L-band", (1_000_000_000, 2_000_000_000))


def _picker(*spectrums):
    picker = MagicMock()
    picker.spectrums = list(spectrums)
    return picker


# ---------------------------------------------------------------------------
# _parse_freq
# ---------------------------------------------------------------------------


class TestParseFreq:
    def test_hcro_transmission_format(self):
        summary = (
            "Activity Title: HCRO Transmission\n"
            "Start Date: 04/14/2026\n"
            "Start Time: 10:00\n"
            "End Date: 04/14/2026\n"
            "End Time: 16:00\n"
            "Center Frequency: 915 (MHz)\n"
            "Bandwidth: 26 MHz"
        )
        # 915 ± 13 MHz -> 902-928 MHz
        assert _parse_freq(summary) == (902_000_000, 928_000_000)

    def test_missing_freq_returns_none(self):
        assert _parse_freq("[ASP] Year 2 Session 225") is None

    def test_fractional_values(self):
        assert _parse_freq("Center Frequency: 1420.5 MHz\nBandwidth: 1.5 MHz") == (
            1_419_750_000,  # 1420.5 - 0.75
            1_421_250_000,  # 1420.5 + 0.75
        )

    def test_only_center_no_bandwidth_returns_none(self):
        assert _parse_freq("Center Frequency: 915 MHz") is None

    def test_only_bandwidth_no_center_returns_none(self):
        assert _parse_freq("Bandwidth: 26 MHz") is None

    def test_case_insensitive(self):
        assert _parse_freq("center frequency: 915 mhz\nbandwidth: 26 mhz") == (
            902_000_000,
            928_000_000,
        )


# ---------------------------------------------------------------------------
# _event_to_observation
# ---------------------------------------------------------------------------


def _mkevent(**kwargs):
    base = {
        "id": "evt-1",
        "summary": "[ASP] Year 2 Session 225",
        "startDateTime": NOW + datetime.timedelta(hours=1),
        "endDateTime": NOW + datetime.timedelta(hours=2),
    }
    base.update(kwargs)
    return base


_DESC_FREQ = "Center Frequency: 915 (MHz)\nBandwidth: 26 MHz"


def _mkallday(**kwargs):
    """An all-day event as get_events returns it: naive midnights."""
    return _mkevent(
        start={"date": "2026-04-15"},
        startDateTime=datetime.datetime(2026, 4, 15),
        endDateTime=datetime.datetime(2026, 4, 16),
        **kwargs,
    )


class TestEventToObservation:
    def test_event_without_freq_is_skipped(self):
        # No parseable band -> cannot mint a meaningful grant -> skip it.
        event = _mkevent()
        assert _event_to_observation(event, "gcal-") is None

    def test_hcro_transmission_event(self):
        event = _mkevent(
            id="hcro-1",
            summary=(
                "Activity Title: HCRO Transmission\n"
                "Center Frequency: 915 (MHz)\n"
                "Bandwidth: 26 MHz"
            ),
        )
        obs = _event_to_observation(event, "gcal-")
        assert obs is not None
        assert obs.ext_id == "gcal-hcro-1"
        # Name should come from Activity Title
        assert obs.name == "HCRO Transmission"
        assert obs.min_freq_hz == 902_000_000
        assert obs.max_freq_hz == 928_000_000

    def test_hcro_transmission_runon_single_line(self):
        # Real calendar events pack every field onto one line with no
        # delimiter between the title and the next label ("TransmissionStart").
        # The name must stop at "Start Date:", not swallow the whole blob.
        event = _mkevent(
            id="hcro-runon",
            summary=(
                "Activity Title: HCRO TransmissionStart Date: 05/28/2026 "
                "Start Time: 10:00 End Date: 05/28/2026 End Time: 16:00 "
                "Center Frequency: 915 (MHz) Bandwidth: 26 MHz"
            ),
        )
        obs = _event_to_observation(event, "gcal-")
        assert obs is not None
        assert obs.name == "HCRO Transmission"
        assert obs.min_freq_hz == 902_000_000
        assert obs.max_freq_hz == 928_000_000

    def test_activity_title_with_no_trailing_fields(self):
        # A clean "Activity Title: X" with no following labels still resolves
        # to X (the end-of-string branch of the title regex). Freq comes from
        # the description so the event survives.
        event = _mkevent(
            id="clean", summary="Activity Title: Just A Title", description=_DESC_FREQ
        )
        obs = _event_to_observation(event, "gcal-")
        assert obs is not None
        assert obs.name == "Just A Title"

    def test_freq_from_description_fallback(self):
        # Observatory sets only a plain title; freq lives in the description.
        event = _mkevent(
            id="desc-freq",
            summary="[ASP] Year 2 Session 300",
            description=_DESC_FREQ,
        )
        obs = _event_to_observation(event, "gcal-")
        assert obs is not None
        assert obs.name == "[ASP] Year 2 Session 300"  # name from native title
        assert obs.min_freq_hz == 902_000_000  # freq from description
        assert obs.max_freq_hz == 928_000_000

    def test_summary_freq_wins_over_description(self):
        event = _mkevent(
            id="both",
            summary="Center Frequency: 915 (MHz)\nBandwidth: 26 MHz",
            description="Center Frequency: 1420 (MHz)\nBandwidth: 10 MHz",
        )
        obs = _event_to_observation(event, "gcal-")
        assert obs is not None
        assert obs.min_freq_hz == 902_000_000  # title wins, not description

    def test_no_id_returns_none(self):
        event = _mkevent(id=None)
        assert _event_to_observation(event, "gcal-") is None

    def test_no_times_returns_none(self):
        event = _mkevent(startDateTime=None, endDateTime=None)
        assert _event_to_observation(event, "gcal-") is None

    def test_all_day_event_is_skipped(self):
        assert _event_to_observation(_mkallday(description=_DESC_FREQ), "gcal-") is None

    def test_event_with_plain_dates_is_skipped(self):
        event = _mkevent(
            description=_DESC_FREQ,
            startDateTime=datetime.date(2026, 4, 15),
            endDateTime=datetime.date(2026, 4, 16),
        )
        assert _event_to_observation(event, "gcal-") is None

    def test_ext_id_uses_prefix(self):
        event = _mkevent(id="abc", description=_DESC_FREQ)
        obs = _event_to_observation(event, "gcal-")
        assert obs is not None
        assert obs.ext_id == "gcal-abc"

        obs2 = _event_to_observation(event, "myprefix-")
        assert obs2 is not None
        assert obs2.ext_id == "myprefix-abc"


# ---------------------------------------------------------------------------
# _events_to_claims
# ---------------------------------------------------------------------------


class TestEventToClaims:
    def test_one_claim_per_spectrum_whatever_the_text_says(self):
        # The text names 915 MHz; the claims cover both spectrums anyway.
        event = _mkevent(
            id="abc", summary="[ASP] Year 2 Session 225", description=_DESC_FREQ
        )
        claims = _events_to_claims([event], "gcal-", [ISM_915, ISM_2400])

        assert [c.ext_id for c in claims] == ["gcal-abc-ISM-915", "gcal-abc-ISM-2400"]
        assert [c.name for c in claims] == [
            "[ASP] Year 2 Session 225 (ISM-915)",
            "[ASP] Year 2 Session 225 (ISM-2400)",
        ]
        assert [c.spectrum_id for c in claims] == ["spec-915", "spec-2400"]
        assert [(c.min_freq_hz, c.max_freq_hz) for c in claims] == [
            (902_000_000, 928_000_000),
            (2_400_000_000, 2_483_500_000),
        ]
        assert all(c.start == event["startDateTime"] for c in claims)
        assert all(c.end == event["endDateTime"] for c in claims)
        assert all(c.description == _DESC_FREQ for c in claims)

    def test_event_with_no_text_is_claimed(self):
        claims = _events_to_claims([_mkevent(id="abc", summary="")], "gcal-", [ISM_915])
        assert [c.name for c in claims] == ["abc (ISM-915)"]

    def test_spaces_in_the_spectrum_name_become_dashes(self):
        claims = _events_to_claims([_mkevent(id="abc")], "gcal-", [LBAND])
        assert claims[0].ext_id == "gcal-abc-ATA-L-band"

    def test_claim_spans_all_of_the_spectrums_ranges(self):
        split = _spectrum("spec-x", "split", (100, 200), (300, 400))
        claims = _events_to_claims([_mkevent(id="abc")], "gcal-", [split])
        assert (claims[0].min_freq_hz, claims[0].max_freq_hz) == (100, 400)

    def test_all_day_event_is_skipped(self):
        assert _events_to_claims([_mkallday()], "gcal-", [ISM_915, ISM_2400]) == []

    def test_no_id_or_times_is_skipped(self):
        assert _events_to_claims([_mkevent(id=None)], "gcal-", [ISM_915]) == []
        no_times = _mkevent(startDateTime=None, endDateTime=None)
        assert _events_to_claims([no_times], "gcal-", [ISM_915]) == []


def _at(hours, **kwargs):
    """A timed event from NOW + hours[0] to NOW + hours[1]."""
    return _mkevent(
        startDateTime=NOW + datetime.timedelta(hours=hours[0]),
        endDateTime=NOW + datetime.timedelta(hours=hours[1]),
        **kwargs,
    )


class TestMergeOverlapping:
    def test_overlapping_events_share_one_claim_per_spectrum(self):
        # Two claims on a spectrum at the same time and priority: ZMS denies one.
        events = [
            _at((3, 8), id="asp", summary="[ASP] Session 122", description="asp"),
            _at((0, 5), id="yeh", summary="AT2026yeh", description="yeh"),
        ]
        claims = _events_to_claims(events, "gcal-", [ISM_915, ISM_2400])

        assert [c.ext_id for c in claims] == ["gcal-yeh-ISM-915", "gcal-yeh-ISM-2400"]
        assert claims[0].name == "AT2026yeh + [ASP] Session 122 (ISM-915)"
        assert claims[0].start == NOW
        assert claims[0].end == NOW + datetime.timedelta(hours=8)
        assert claims[0].description == "yeh\n\nasp"

    def test_touching_events_are_merged(self):
        events = [_at((0, 2), id="a"), _at((2, 4), id="b")]
        claims = _events_to_claims(events, "gcal-", [ISM_915])
        assert [(c.ext_id, c.end) for c in claims] == [
            ("gcal-a-ISM-915", NOW + datetime.timedelta(hours=4))
        ]

    def test_separate_events_keep_their_own_claims(self):
        events = [_at((0, 2), id="a"), _at((3, 4), id="b")]
        claims = _events_to_claims(events, "gcal-", [ISM_915])
        assert [c.ext_id for c in claims] == ["gcal-a-ISM-915", "gcal-b-ISM-915"]

    def test_a_chain_of_overlaps_is_one_claim(self):
        # a overlaps b, b overlaps c; a and c don't touch.
        events = [_at((0, 3), id="a"), _at((2, 6), id="b"), _at((5, 9), id="c")]
        claims = _events_to_claims(events, "gcal-", [ISM_915])
        assert len(claims) == 1
        assert claims[0].end == NOW + datetime.timedelta(hours=9)

    def test_an_event_inside_another_keeps_the_longer_end(self):
        events = [_at((0, 10), id="a"), _at((2, 3), id="b"), _at((11, 12), id="c")]
        claims = _events_to_claims(events, "gcal-", [ISM_915])
        assert [(c.ext_id, c.end) for c in claims] == [
            ("gcal-a-ISM-915", NOW + datetime.timedelta(hours=10)),
            ("gcal-c-ISM-915", NOW + datetime.timedelta(hours=12)),
        ]

    def test_same_start_is_ordered_by_id(self):
        events = [_at((0, 2), id="b"), _at((0, 1), id="a")]
        claims = _events_to_claims(events, "gcal-", [ISM_915])
        assert claims[0].ext_id == "gcal-a-ISM-915"

    def test_an_all_day_event_does_not_join_a_run(self):
        events = [_at((0, 2), id="a"), _mkallday(id="d"), _at((3, 4), id="b")]
        claims = _events_to_claims(events, "gcal-", [ISM_915])
        assert [c.ext_id for c in claims] == ["gcal-a-ISM-915", "gcal-b-ISM-915"]

    def test_a_long_name_and_description_fit_zms(self):
        events = [
            _at((0, 2), id=f"e{i}", summary="x" * 100, description="y" * 3000)
            for i in range(4)
        ]
        claims = _events_to_claims(events, "gcal-", [ISM_2400])
        assert len(claims[0].name) == 256
        assert claims[0].name.endswith("… (ISM-2400)")
        assert len(claims[0].description) == 4096


# ---------------------------------------------------------------------------
# GcalSource integration
# ---------------------------------------------------------------------------


def _mksource(**kwargs):
    base = {
        "source_type": "gcal",
        "source_name": "ata",
        "calendar_id": "cal-id",
        "calendar_token": "tok",
    }
    base.update(kwargs)
    return GcalSource(**base)


class TestGcalSource:
    def test_properties(self):
        src = _mksource()
        assert src.source_type == "gcal"
        assert src.source_name == "ata"
        assert src.ext_id_prefix == "gcal-"
        assert src.protect_started is False
        assert src.writes_observations is False
        assert src.correlate_repushes is False
        assert src.claim_lookback is None
        # Below the ODS default (1000) so an observation preempts a calendar block.
        assert src.priority == 900

    def test_priority_is_configurable(self):
        assert _mksource(priority=500).priority == 500

    def test_custom_ext_id_prefix(self):
        src = _mksource(ext_id_prefix="ata-")
        assert src.ext_id_prefix == "ata-"

    def test_fetch_converts_events_and_skips_freqless(self):
        src = _mksource()
        fake_events = [
            _mkevent(id="a", summary="regular"),  # no freq -> skipped
            _mkevent(
                id="b",
                summary=(
                    "Activity Title: HCRO Transmission\n"
                    "Center Frequency: 915 (MHz)\nBandwidth: 26 MHz"
                ),
            ),
        ]
        with patch("ra_ingest.sources.gcal.get_events", return_value=fake_events):
            obs_list = src.fetch_observations()

        assert len(obs_list) == 1
        assert obs_list[0].ext_id == "gcal-b"
        assert obs_list[0].min_freq_hz == 902_000_000  # parsed

    def test_fetch_raises_on_network_error(self):
        from ra_ingest.sources.protocol import SourceFetchError

        src = _mksource()
        with patch(
            "ra_ingest.sources.gcal.get_events", side_effect=RuntimeError("boom")
        ):
            with pytest.raises(SourceFetchError):
                src.fetch_observations()

    def test_fetch_raises_on_api_non_200(self):
        """David's get_events sys.exit()s on non-200; we convert to SourceFetchError."""
        from ra_ingest.sources.protocol import SourceFetchError

        src = _mksource()
        with patch("ra_ingest.sources.gcal.get_events", side_effect=SystemExit("403")):
            with pytest.raises(SourceFetchError):
                src.fetch_observations()

    def test_fetch_skips_all_day_events(self):
        src = _mksource()
        fake_events = [_mkallday(id="a", description=_DESC_FREQ)]
        with patch("ra_ingest.sources.gcal.get_events", return_value=fake_events):
            assert src.fetch_observations() == []


class TestGcalSourceSpectrums:
    def _fetch(self, src, events):
        with patch("ra_ingest.sources.gcal.get_events", return_value=events):
            return src.fetch_observations()

    def test_every_timed_event_claims_each_spectrum(self):
        src = _mksource(
            spectrum_names=["ISM-915", "ISM-2400"],
            picker=_picker(ISM_915, ISM_2400, LBAND),
        )
        events = [
            _at((1, 2), id="a", summary="[ASP] Year 2 Session 225"),  # no freq
            _at((3, 4), id="b", summary="Kelsey Observing", description=_DESC_FREQ),
            _mkallday(id="c", summary="Luigi Nexus Testing"),
        ]
        obs = self._fetch(src, events)
        assert [o.ext_id for o in obs] == [
            "gcal-a-ISM-915",
            "gcal-a-ISM-2400",
            "gcal-b-ISM-915",
            "gcal-b-ISM-2400",
        ]

    def test_star_claims_every_spectrum(self):
        src = _mksource(spectrum_names=["*"], picker=_picker(ISM_915, LBAND))
        obs = self._fetch(src, [_mkevent(id="a")])
        assert [o.spectrum_id for o in obs] == ["spec-915", "spec-l"]

    def test_a_missing_spectrum_is_left_out(self):
        src = _mksource(spectrum_names=["ISM-915", "ISM-2400"], picker=_picker(ISM_915))
        obs = self._fetch(src, [_mkevent(id="a")])
        assert [o.ext_id for o in obs] == ["gcal-a-ISM-915"]

    def test_none_found_raises_so_the_claims_are_kept(self):
        # e.g. the spectrum list failed to load: an empty fetch would delete
        # every calendar claim, so the cycle is skipped instead.
        src = _mksource(spectrum_names=["ISM-915"], picker=_picker())
        with pytest.raises(SourceFetchError):
            self._fetch(src, [_mkevent(id="a")])

    def test_a_spectrum_with_no_range_is_not_claimed(self):
        empty = _spectrum("spec-e", "empty")
        src = _mksource(spectrum_names=["empty"], picker=_picker(empty))
        with pytest.raises(SourceFetchError):
            self._fetch(src, [_mkevent(id="a")])

    def test_overlapping_events_are_merged(self):
        src = _mksource(spectrum_names=["ISM-915"], picker=_picker(ISM_915))
        obs = self._fetch(src, [_at((0, 5), id="a"), _at((3, 8), id="b")])
        assert [(o.ext_id, o.end) for o in obs] == [
            ("gcal-a-ISM-915", NOW + datetime.timedelta(hours=8))
        ]

    def test_a_conversion_error_raises_so_the_claims_are_kept(self):
        src = _mksource(spectrum_names=["ISM-915"], picker=_picker(ISM_915))
        with patch(
            "ra_ingest.sources.gcal._events_to_claims", side_effect=RuntimeError("boom")
        ):
            with pytest.raises(SourceFetchError):
                self._fetch(src, [_mkevent(id="a")])

    def test_names_need_a_picker(self):
        with pytest.raises(ValueError):
            _mksource(spectrum_names=["ISM-915"])
