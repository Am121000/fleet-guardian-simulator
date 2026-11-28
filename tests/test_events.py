from sim.events import CATEGORIES, IMPACTS, EventSchedule
from sim.vehicles import CENTER, CONGESTION_FACTOR, Fleet, NO_DISPATCH, meters_between

from conftest import T0


def test_every_venue_inside_ops_area_and_on_the_road_network(net):
    for e in EventSchedule(T0).catalog:
        assert meters_between(e.lat, e.lon, *CENTER) < 7000, e.event_id
        node = net.nearest_node(e.lat, e.lon)
        la, lo = net.node_ll[node]
        assert meters_between(e.lat, e.lon, la, lo) < 400, e.event_id
        assert e.category in CATEGORIES and e.impact in IMPACTS
        assert e.expected_attendance > 0 and e.radius_m > 0 and e.duration_min > 0


def test_demo_always_has_an_active_and_upcoming_event():
    sch = EventSchedule(T0)
    active = [e.event_id for e in sch.active(T0)]
    assert "evt-ipl-chinnaswamy" in active
    up = sch.upcoming(T0)
    assert up and up[0].event_id == "evt-shift-brigade"           # starts in 5 minutes
    assert any(e.event_id == "evt-concert-palace" and 5 <= sch.start_of(e) / 60 - T0 / 60 <= 10 for e in up)
    cats = {e.category for e in sch.catalog}
    assert cats == set(CATEGORIES)
    # later the IPL match is over and the concert is active
    later = T0 + 4 * 3600 - 20 * 60
    assert "evt-ipl-chinnaswamy" not in [e.event_id for e in sch.active(later)]


def test_congestion_slows_vehicles_near_an_active_event(net):
    sch = EventSchedule(T0)
    fleet = Fleet(12, 7, net, sch)
    ipl = next(e for e in sch.catalog if e.event_id == "evt-ipl-chinnaswamy")
    near, far = fleet.vehicles[3], fleet.vehicles[4]
    near.last_ll = (ipl.lat + 0.004, ipl.lon)               # about 440 m away, inside 2x radius
    far.last_ll = (13.05, 77.50)                            # well away from every active venue
    fleet.apply_events(T0)
    assert near.slow == CONGESTION_FACTOR and far.slow == 1.0
    for v in (near, far):                                    # same road state, so only the factor differs
        v.stop_ticks, v.length, v.s = 0, 500.0, 0.0
        v.way, v.cruise = near.way, 0.8
    assert abs(near.cruise_target() / far.cruise_target() - CONGESTION_FACTOR) < 1e-9
    fleet.events = None
    fleet.apply_events(T0)
    assert near.slow == 1.0                                  # no active events: congestion clears


def test_share_of_vehicles_sent_to_venue_deterministically(net):
    def dispatched(seed):
        f = Fleet(40, seed, net, EventSchedule(T0), event_share=0.25)
        f.apply_events(T0)
        return sorted(v.idx for v in f.vehicles if v.dispatched_to == "evt-ipl-chinnaswamy")
    a, b = dispatched(7), dispatched(7)
    assert a == b and len(a) == round(0.25 * (40 - len(NO_DISPATCH)))
    assert not set(a) & set(NO_DISPATCH)
    assert dispatched(8) != a
    assert Fleet(12, 7, net, EventSchedule(T0), event_share=0.0).vehicles[3].dispatched_to is None


def test_vehicles_are_already_around_an_event_that_is_live_at_start(net):
    f = Fleet(12, 7, net, EventSchedule(T0), event_share=1.0)
    f.apply_events(T0)
    chosen = [v for v in f.vehicles if v.dispatched_to == "evt-ipl-chinnaswamy"]
    assert chosen and all(meters_between(*v.last_ll, 12.9788, 77.5996) < 1200 for v in chosen)


def test_dispatched_vehicles_reach_the_venue_then_roam(net):
    sch = EventSchedule(T0)
    f = Fleet(12, 7, net, sch, event_share=1.0, scale=6.0)
    f.apply_events(T0)                                       # the IPL match is already live: vehicles start near it
    later = T0 + 11 * 60                                     # the Palace Grounds concert has started by now
    f.apply_events(later)
    chosen = [v for v in f.vehicles if v.heading_to == "evt-concert-palace"]
    assert chosen
    best, arrived = 1e9, False
    for t in range(1500):
        f.tick(later + t, 1.0)
        for v in chosen:
            best = min(best, meters_between(*v.last_ll, 13.0058, 77.5800))
            if v.heading_to != "evt-concert-palace":
                arrived = True                               # reached the venue (it may then be sent to a later event)
    assert best < 300
    assert arrived
