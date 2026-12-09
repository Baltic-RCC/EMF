import json
from unittest import mock

import pandas as pd
import pytest

from emf.model_quality import quality_rules
from emf.model_quality.quality_rules import (check_crossborder_inconsistencies, check_generator_quality,
                                             check_line_impedance, check_line_limits, check_lt_pl_crossborder,
                                             check_outage_inconsistencies, check_reactive_power_limits,
                                             get_uap_outages_from_scenario_time)
from emf.model_quality.quality_functions import set_quality_flag

SCENARIO = {"pmd:timeHorizon": "1D", "pmd:scenarioDate": "2025-07-06T09:30:00Z"}


def cim_object(object_id, object_type, attributes):
    return [(object_id, "Type", object_type)] + [(object_id, key, str(value)) for key, value in attributes.items()]


def elastic_handler(docs_by_index):
    """Handler whose elastic_service.get_docs_by_query returns a DataFrame per index, or raises it if it's an exception"""
    def get_docs_by_query(index, **kwargs):
        result = docs_by_index[index]
        if isinstance(result, Exception):
            raise result
        return result.copy()

    handler = mock.MagicMock()
    handler.elastic_service.get_docs_by_query.side_effect = get_docs_by_query
    return handler


# --- Kruonis / Riga TEC generators

def generators(make_triplets, units):
    rows = []
    for number, (name, p) in enumerate(units):
        rows += cim_object(f"g{number}", "SynchronousMachine", {"IdentifiedObject.name": name, "RotatingMachine.p": p})
    return make_triplets(rows)


@pytest.mark.parametrize("p_values, running, check", [
    ([-200, -200, 0, 0], 2, True),
    ([-200, -200, -200, 0], 3, False),
    ([-200, -200, 150, 0], 3, False),  # pumping (p > 0 in load sign convention) counts as running
    ([0, 0, 0, 0], 0, True),
])
def test_kruonis_check_fails_when_three_or_more_units_run(make_triplets, p_values, running, check):
    units = [(f"KHAE_G{number}", p) for number, p in enumerate(p_values, start=1)] + [("OTHER_G1", -500)]

    report = check_generator_quality({}, generators(make_triplets, units))

    assert report["kruonis_generators"] == running
    assert report["kruonis_check"] is check
    assert report["kruonis_total_p"] == sum(abs(p) for p in p_values)


@pytest.mark.parametrize("p_values, running, check", [
    ([-100, -100, 0.000001], 2, True),
    ([-100, -100, -0.1], 3, False),
])
def test_rtec_check_ignores_units_with_negligible_output(make_triplets, p_values, running, check):
    units = [(f"RTEC{number}_G", p) for number, p in enumerate(p_values, start=1)]

    report = check_generator_quality({}, generators(make_triplets, units))

    assert report["rtec_generators"] == running
    assert report["rtec_check"] is check


def test_generator_checks_are_not_evaluated_without_kruonis_and_rtec(make_triplets):
    report = check_generator_quality({"existing": 1}, generators(make_triplets, [("OTHER_G1", -500)]))

    assert report == {"existing": 1, "kruonis_generators": None, "kruonis_check": None, "kruonis_total_p": None,
                      "rtec_generators": None, "rtec_check": None, "rtec_total_p": None}


# --- LT-PL cross-border flow

def lt_pl_tieflows(flow_1, flow_2):
    return pd.DataFrame({
        "cross_border": ["LT-PL", "LT-PL", "LT-PL", "LT-LV"],
        "IdentifiedObject.name_TieFlow": ["LT", "LT", "PL", "LT"],
        "IdentifiedObject.shortName_EquivalentInjection": ["XEL_AL11", "XEL_AL12", "XEL_AL11", "XEL_AL11"],
        "SvPowerFlow.p": [flow_1, flow_2, 9999.0, 9999.0],
    })


@pytest.mark.parametrize("flow_1, flow_2, expected_flow, check", [
    (200.0, 210.0, 205.0, True),
    (300.0, 280.0, 290.0, False),
    (-300.0, -280.0, -290.0, False),
    (0.0, 0.0, 0.0, True),
])
def test_lt_pl_flow_is_mean_of_lt_side_boundary_points_and_checked_against_border_limit(flow_1, flow_2,
                                                                                         expected_flow, check):
    report = check_lt_pl_crossborder({}, network=None, border_limit="250", tieflow_data=lt_pl_tieflows(flow_1, flow_2))

    assert report == {"lt_pl_flow": expected_flow, "lt_pl_xborder_check": check}


def test_lt_pl_check_is_not_evaluated_when_a_boundary_point_is_missing():
    tieflow_data = lt_pl_tieflows(100.0, 100.0).iloc[[0, 2, 3]]

    report = check_lt_pl_crossborder({}, network=None, border_limit="250", tieflow_data=tieflow_data)

    assert report == {"lt_pl_flow": None, "lt_pl_xborder_check": None}


@pytest.mark.parametrize("given_tieflow_data", [None, pd.DataFrame()])
def test_lt_pl_check_computes_tieflow_data_when_not_given(given_tieflow_data):
    network = mock.sentinel.network
    with mock.patch.object(quality_rules, "get_tieflow_data", return_value=lt_pl_tieflows(100.0, 120.0)) as get_tieflows:
        report = check_lt_pl_crossborder({}, network, border_limit="250", tieflow_data=given_tieflow_data)

    get_tieflows.assert_called_once_with(network)
    assert report["lt_pl_flow"] == 110.0


# --- cross-border connection status

def boundary_point(xnode, from_tso, to_tso, line_ends, boundary="true"):
    """X-node ConnectivityNode with one ACLineSegment end per TSO, line_ends: [(control area name, line name, connected)]"""
    rows = cim_object(f"cn_{xnode}", "ConnectivityNode", {
        "IdentifiedObject.name": xnode,
        "ConnectivityNode.boundaryPoint": boundary,
        "ConnectivityNode.fromEndNameTso": from_tso,
        "ConnectivityNode.toEndNameTso": to_tso,
    })
    for area, line_name, connected in line_ends:
        line = f"acl_{xnode}_{area}"
        rows += cim_object(line, "ACLineSegment", {"IdentifiedObject.name": line_name})
        rows += cim_object(f"t_{line}", "Terminal", {"IdentifiedObject.name": f"{line_name} T1",
                                                     "Terminal.ConductingEquipment": line,
                                                     "Terminal.ConnectivityNode": f"cn_{xnode}",
                                                     "ACDCTerminal.connected": str(connected).lower()})
        rows += cim_object(f"tf_{line}", "TieFlow", {"TieFlow.ControlArea": f"ca_{area}", "TieFlow.Terminal": f"t_{line}"})
    return rows


def control_areas(*names):
    return [row for name in names for row in cim_object(f"ca_{name}", "ControlArea", {"IdentifiedObject.name": name})]


def test_crossborder_line_connected_on_one_side_only_is_inconsistent(make_triplets):
    rows = control_areas("LT", "LV")
    rows += boundary_point("XLT_LV1", "Litgrid", "Augstsprieguma tikls", [("LT", "LT-LV 1", True), ("LV", "LV-LT 1", True)])
    rows += boundary_point("XLT_LV2", "Litgrid", "Augstsprieguma tikls", [("LT", "LT-LV 2", True), ("LV", "LV-LT 2", False)])

    report = check_crossborder_inconsistencies({}, make_triplets(rows))

    assert report["xborder_consistency_check"] is False
    assert report["xborder_inconsistencies"] == [{"xb_key": "XLT_LV2", "lines": [
        {"country": "LT", "name": "LT-LV 2", "connected": True},
        {"country": "LV", "name": "LV-LT 2", "connected": False},
    ]}]


@pytest.mark.parametrize("to_tso, boundary", [("Belenergo", "true"), ("Augstsprieguma tikls", "false")],
                         ids=["tso-not-in-check-list", "not-a-boundary-point"])
def test_crossborder_check_only_covers_boundary_points_between_listed_tsos(make_triplets, to_tso, boundary):
    rows = control_areas("LT", "BY")
    rows += boundary_point("XLT_BY1", "Litgrid", to_tso, [("LT", "LT-BY 1", True), ("BY", "BY-LT 1", False)],
                           boundary=boundary)

    report = check_crossborder_inconsistencies({}, make_triplets(rows))

    assert report == {"xborder_inconsistencies": [], "xborder_consistency_check": True}


def test_crossborder_check_is_not_evaluated_without_tieflows(make_triplets):
    rows = boundary_point("XLT_LV1", "Litgrid", "Augstsprieguma tikls", [("LT", "LT-LV 1", True)])
    data = make_triplets(rows).query("VALUE != 'TieFlow'")

    report = check_crossborder_inconsistencies({}, data)

    assert report == {"xborder_inconsistencies": None, "xborder_consistency_check": None}


# --- outages vs ELK

REPORT_DATE = "2025-07-05T08:00:00.000Z"


def outage(name, mrid="None", eic=None, start="2025-07-01T00:00:00Z", end="2025-07-10T00:00:00Z", area="Lithuania",
           asset_type="LINE", outage_type="OUT"):
    return {"name": name, "mrid": mrid, "eic": eic, "start_date": start, "end_date": end, "Area": area,
            "asset_type": asset_type, "outage_type": outage_type, "Merge": "week", "reportParsedDate": REPORT_DATE}


def eic_mrid_map(*eics):
    return pd.DataFrame({"eic": list(eics), "mrid": [f"_mrid_{eic}" for eic in eics]}, dtype=object)


def outages_handler(outages, critical_elements=None):
    """Handler returning outages as the latest UAP batch and critical_elements as config-network"""
    handler = elastic_handler({"opc-outages-baltics*": pd.DataFrame(outages), "config-network": critical_elements})
    handler.elastic_service.client.search.return_value = {
        "hits": {"hits": [{"fields": {"reportParsedDate": [REPORT_DATE]}}]}}
    return handler


def uap_outages(handler, time_horizon="1D", mrid_map=None):
    return get_uap_outages_from_scenario_time(handler, time_horizon, SCENARIO["pmd:scenarioDate"],
                                              eic_mrid_map() if mrid_map is None else mrid_map)


def test_outages_active_at_scenario_time_are_used():
    handler = outages_handler([
        outage("active", mrid="_m1"),
        outage("special switching state", mrid="_m2", outage_type="SSS"),
        outage("not started yet", mrid="_m3", start="2025-07-07T00:00:00Z"),
        outage("already ended", mrid="_m4", end="2025-07-06T09:00:00Z"),
        outage("other area", mrid="_m5", area="Poland"),
        outage("generation unit", mrid="_m6", asset_type="PROD"),
    ])

    assert uap_outages(handler)["name"].tolist() == ["active", "special switching state", "other area"]


def test_outage_mrid_comes_from_uap_or_is_mapped_by_eic():
    ignored_eic = quality_rules.OUTAGE_IGNORED_UNMAPPED_EICS.split(",")[0]
    handler = outages_handler([
        outage("own mrid", mrid="_m1", eic="E1"),
        outage("mapped by eic", eic="E2"),
        outage("unmapped", eic="E3"),
        outage("ignored unmapped", eic=ignored_eic),
    ])

    mrids = uap_outages(handler, mrid_map=eic_mrid_map("E1", "E2")).set_index("name")["mrid"]

    assert mrids.fillna("missing").to_dict() == {"own mrid": "m1", "mapped by eic": "mrid_E2", "unmapped": "missing",
                                                 "ignored unmapped": "missing"}


@pytest.mark.parametrize("time_horizon, merge_type", [
    ("1D", "Week"), ("2D", "Week"), ("ID", "Week"), ("09", "Week"), ("WK", "Week"), ("MO", "Month"), ("YR", "Year"),
])
def test_outages_come_from_latest_uap_of_time_horizon(time_horizon, merge_type):
    handler = outages_handler([outage("active", mrid="_m1")])

    uap_outages(handler, time_horizon)

    search = handler.elastic_service.client.search.call_args.kwargs
    assert search["query"] == {"bool": {"must": [{"match": {"Merge": merge_type}}]}}
    assert (search["size"], search["sort"]) == (1, [{"reportParsedDate": {"order": "desc"}}])
    assert handler.elastic_service.get_docs_by_query.call_args.kwargs["query"] == {"bool": {"must": [
        {"match": {"reportParsedDate": REPORT_DATE}}, {"match": {"Merge": merge_type}}]}}


def grid_node(country, voltage):
    """Topological node of a voltage level in given country"""
    return (cim_object(f"gr_{country}", "GeographicalRegion", {"IdentifiedObject.name": country}) +
            cim_object(f"sgr_{country}", "SubGeographicalRegion", {"SubGeographicalRegion.Region": f"gr_{country}"}) +
            cim_object(f"ss_{country}", "Substation", {"Substation.Region": f"sgr_{country}"}) +
            cim_object(f"bv_{voltage}", "BaseVoltage", {"BaseVoltage.nominalVoltage": voltage}) +
            cim_object(f"vl_{country}_{voltage}", "VoltageLevel", {"VoltageLevel.Substation": f"ss_{country}"}) +
            cim_object(f"tn_{country}_{voltage}", "TopologicalNode", {
                "TopologicalNode.BaseVoltage": f"bv_{voltage}",
                "TopologicalNode.ConnectivityNodeContainer": f"vl_{country}_{voltage}"}))


def grid_element(element, nodes, connected, equipment_type="ACLineSegment"):
    """Equipment with a terminal on each node"""
    rows = cim_object(element, equipment_type, {"IdentifiedObject.name": f"{element} name"})
    for end, (node, end_connected) in enumerate(zip(nodes, connected), start=1):
        rows += cim_object(f"{element}_t{end}", "Terminal", {"Terminal.ConductingEquipment": element,
                                                             "Terminal.TopologicalNode": node,
                                                             "ACDCTerminal.connected": str(end_connected).lower()})
    return rows


def line(element, country="LT", voltage=330, connected=(True, True)):
    node = f"tn_{country}_{voltage}"
    return grid_node(country, voltage) + grid_element(element, [node, node], connected)


def tie_line_half(element, xnode, country="LT", voltage=330, connected=False):
    """Line from a node in given country to boundary node xnode, connected on boundary side"""
    return grid_node(country, voltage) + grid_element(element, [f"tn_{country}_{voltage}", xnode], [connected, True])


def machine(element, country="LT", voltage=330, connected=True):
    return grid_node(country, voltage) + grid_element(element, [f"tn_{country}_{voltage}"], [connected],
                                                      "SynchronousMachine")


def boundary_node(xnode, eic):
    return cim_object(xnode, "TopologicalNode", {"IdentifiedObject.energyIdentCodeEic": eic,
                                                 "TopologicalNode.boundaryPoint": "true"})


def outage_grid(make_triplets, *elements):
    """Grid of given elements plus a boundary node and a generator, as every CGM has, each tn_ node fed by a tie line"""
    rows = boundary_node("xn_0", "10T-XN-0") + machine("G0", voltage=10)
    for element in elements:
        rows += element
    for node in {row[0] for row in rows if row[1:] == ("Type", "TopologicalNode") and row[0].startswith("tn_")}:
        rows += feeder(*node.split("_")[1:])
    return make_triplets(rows).drop_duplicates()


def check_outages(network, outages, critical_elements=()):
    """Outage check with given UAP outages and config-network entries of given model elements"""
    config_network = pd.DataFrame({"eic": [f"E_{element}" for element in critical_elements],
                                   "mrid": [f"_{element}" for element in critical_elements]}, dtype=object)
    return check_outage_inconsistencies({}, network, outages_handler(outages, config_network), SCENARIO)


def expected_states(report):
    return {item["grid_id"]: item["expected"] for item in report["outage_inconsistencies"]}


def test_planned_outages_are_expected_off_and_other_open_critical_elements_on(make_triplets):
    network = outage_grid(make_triplets,
                          line("L1"),  # planned, in service
                          line("L2", connected=(True, False)),  # planned, open on one side only
                          line("L3", connected=(False, False)),  # planned, open
                          line("L4", connected=(True, False)),  # critical, open on one side
                          line("L5", connected=(False, False)),  # open, not critical
                          line("L6", voltage=110, connected=(False, False)),  # critical, below min nominal voltage
                          line("L7", country="PL", connected=(False, False)),  # critical, outside outage areas
                          machine("G1", connected=False))  # critical, open
    outages = [outage("L1 outage", mrid="_L1", eic="E_L1"), outage("L2 outage", mrid="_L2"),
               outage("L3 outage", mrid="_L3")]

    report = check_outages(network, outages, ["L4", "L6", "L7", "G1"])

    assert expected_states(report) == {"L1": "disconnected", "L2": "disconnected", "L4": "connected",
                                       "G1": "connected"}
    entries = {item["grid_id"]: item for item in report["outage_inconsistencies"]}
    assert entries["L1"] == {"name": "L1 outage", "grid_id": "L1", "eic": "E_L1", "expected": "disconnected"}
    assert entries["L4"] == {"name": "L4 name", "grid_id": "L4", "eic": "E_L4", "expected": "connected"}
    assert report["outage_unmapped"] == []
    assert report["outage_check"] is False


def test_open_paired_tie_lines_are_expected_on_unless_neighbour_half_is_out_or_unverifiable(make_triplets):
    network = outage_grid(make_triplets,
                          boundary_node("xn_1", "10T-LT-LV-1"), tie_line_half("T1", "xn_1"),
                          tie_line_half("T2", "xn_1", country="LV"),  # both halves in outage areas
                          boundary_node("xn_2", "10T-LT-PL-2"), tie_line_half("T3", "xn_2", voltage=400),
                          tie_line_half("T4", "xn_2", country="PL", voltage=400),  # neighbour half in outage
                          boundary_node("xn_3", "10T-LT-PL-3"), tie_line_half("T5", "xn_3"),
                          tie_line_half("T6", "xn_3", country="PL"),  # neighbour half with unmapped outage
                          boundary_node("xn_4", "10T-LT-RU-00001W"), tie_line_half("T7", "xn_4"),
                          tie_line_half("T8", "xn_4", country="RU"),  # excluded border line
                          boundary_node("xn_5", "10T-LT-PL-5"), tie_line_half("T9", "xn_5"))  # not paired
    outages = [outage("T4 outage", mrid="_T4", area="Poland"), outage("T6 outage", eic="10T-LT-PL-3", area="Poland")]

    report = check_outages(network, outages)

    assert expected_states(report) == {"T1": "connected", "T2": "connected", "T3": "connected", "T5": "connected"}
    assert {item["grid_id"]: item["eic"] for item in report["outage_inconsistencies"]}["T1"] == "10T-LT-LV-1"


def test_planned_outages_without_mrid_or_missing_in_model_are_unmapped(make_triplets, caplog):
    network = outage_grid(make_triplets, line("L1", connected=(False, False)))
    ignored_eic = quality_rules.OUTAGE_IGNORED_UNMAPPED_EICS.split(",")[0]
    outages = [outage("L1 outage", mrid="_L1"), outage("no mrid", eic="E9"),
               outage("not in model", mrid="_X1", eic="E10"), outage("ignored unmapped", eic=ignored_eic),
               outage("other area", eic="E11", area="Poland")]

    report = check_outages(network, outages)

    assert report["outage_unmapped"] == [{"name": "no mrid", "grid_id": None, "eic": "E9"},
                                         {"name": "not in model", "grid_id": "X1", "eic": "E10"}]
    assert report["outage_inconsistencies"] == []
    assert report["outage_check"] is False
    assert "['no mrid']" in caplog.text


def test_outage_check_passes_when_model_matches_outages(make_triplets):
    network = outage_grid(make_triplets, line("L1", connected=(False, False)), line("L2"))

    report = check_outages(network, [outage("L1 outage", eic="E_L1")], ["L1", "L2"])

    assert report == {"outage_inconsistencies": [], "outage_unmapped": [], "outage_check": True}


def test_outage_check_sees_outages_modelled_with_open_breakers(make_triplets):
    bays = [cim_object(node, "TopologicalNode", {"TopologicalNode.BaseVoltage": "bv_330",
                                                 "TopologicalNode.ConnectivityNodeContainer": "vl_LT_330"})
            for node in ("C1", "C2", "C3", "C4")]
    network = outage_grid(make_triplets, line("L0"), *bays,
                          grid_element("L1", ["C1", "C2"], [True, True]) +  # planned
                          breaker("B1", ["C1", "tn_LT_330"]) + breaker("B2", ["C2", "tn_LT_330"]),
                          grid_element("L2", ["C3", "C4"], [True, True]) +  # critical
                          breaker("B3", ["C3", "tn_LT_330"]) + breaker("B4", ["C4", "tn_LT_330"]))

    report = check_outages(network, [outage("L1 outage", mrid="_L1")], ["L2"])

    assert expected_states(report) == {"L2": "connected"}


def test_outage_check_is_not_evaluated_when_elastic_fails(make_triplets):
    handler = elastic_handler({"config-network": ConnectionError("elastic down")})

    report = check_outage_inconsistencies({}, outage_grid(make_triplets), handler, SCENARIO)

    assert report == {"outage_inconsistencies": None, "outage_unmapped": None, "outage_check": None}


def breaker(element, nodes, is_open=True, equipment_type="Breaker"):
    return grid_element(element, nodes, [True, True], equipment_type) + [(element, "Switch.open", str(is_open).lower())]


def test_elements_are_out_or_half_open_by_open_terminals_or_open_breakers(make_triplets):
    """Substations A and B are fed over tie line T1, other nodes are line bays and units behind breakers"""
    network = make_triplets(
        grid_node("LT", 330) + boundary_node("xn_1", "10T-X-1") + boundary_node("xn_2", "10T-X-2") +
        grid_element("T1", ["A", "xn_1"], [True, True]) + grid_element("LD", ["B"], [True], "EnergyConsumer") +
        grid_element("L1", ["A", "B"], [True, True]) +
        grid_element("L2", ["A", "B"], [False, False]) +
        grid_element("L3", ["A", "B"], [True, False]) +
        # breakers open on both ends, line reactor and closed earthing switch in the bays
        grid_element("L4", ["C1", "C2"], [True, True]) + breaker("BR4a", ["C1", "A"]) + breaker("BR4b", ["C2", "B"]) +
        grid_element("SH4", ["C1"], [True], "LinearShuntCompensator") +
        breaker("GD4", ["C2", "GN"], is_open=False, equipment_type="GroundDisconnector") +
        grid_element("GR4", ["GN"], [True], "Ground") +
        grid_element("L5", ["A", "D"], [True, True]) + breaker("BR5", ["D", "B"]) +  # breaker open on one end
        grid_element("L6", ["K", "B"], [True, True]) + breaker("BR6", ["K", "A"], is_open=False) +  # closed breaker
        # line in two sections, breakers open on both ends
        grid_element("S1", ["C3", "J"], [True, True]) + grid_element("S2", ["J", "C4"], [True, True]) +
        breaker("BR7a", ["C3", "A"]) + breaker("BR7b", ["C4", "B"]) +
        grid_element("T2", ["F", "xn_2"], [True, True]) + breaker("BR8", ["F", "A"]) +  # tie line open on own side
        # unit with its own load behind an open breaker on the transformer high-voltage side
        grid_element("G1", ["U1"], [True], "SynchronousMachine") + grid_element("AUX1", ["U1"], [True], "EnergyConsumer") +
        grid_element("TR1", ["U1", "E1"], [True, True], "PowerTransformer") + breaker("BR9", ["E1", "A"]) +
        grid_element("G2", ["U2"], [True], "SynchronousMachine") +
        grid_element("TR2", ["U2", "A"], [True, True], "PowerTransformer"))

    elements = quality_rules.get_model_elements(network)

    states = elements.loc[["L1", "L2", "L3", "L4", "L5", "L6", "S1", "S2", "T1", "T2", "G1", "G2"]]
    assert set(states.index[states["out"]]) == {"L2", "L4", "S1", "S2", "T2", "G1"}
    assert set(states.index[states["half_open"]]) == {"L3", "L5"}


def feeder(country="LT", voltage=330):
    """Tie line and load keeping the node of given country and voltage live"""
    xnode = f"xn_{country}_{voltage}"
    return (boundary_node(xnode, f"10T-{country}-{voltage}") +
            tie_line_half(f"F_{country}_{voltage}", xnode, country, voltage, connected=True) +
            grid_element(f"LD_{country}_{voltage}", [f"tn_{country}_{voltage}"], [True], "EnergyConsumer"))


def test_collected_outages_are_open_lines_and_planned_units_in_outage_areas(make_triplets):
    network = make_triplets(
        feeder() + feeder("LT", 110) + feeder("LT", 10) + feeder("PL", 400) +
        line("L1") +  # in service
        line("L2", connected=(False, False)) +
        line("L3", connected=(True, False)) +  # planned, open on one end
        line("L4", voltage=110, connected=(False, False)) +  # below min nominal voltage
        line("L5", country="PL", voltage=400, connected=(False, False)) +  # outside outage areas
        machine("G1", voltage=10, connected=False) +  # planned
        machine("G2", voltage=10, connected=False) +  # not planned
        boundary_node("xn_1", "10T-LT-LV-1") + tie_line_half("T1", "xn_1") +
        boundary_node("xn_2", quality_rules.OUTAGE_EXCLUDED_EICS.split(",")[0]) + tie_line_half("T2", "xn_2")
    ).drop_duplicates()
    outages = [outage("L3 outage", mrid="_L3"), outage("G1 outage", mrid="_G1", asset_type="GEN")]
    config_network = pd.DataFrame({"eic": ["E_L2"], "mrid": ["_L2"]}, dtype=object)

    rows = quality_rules.collect_model_outages(network, outages_handler(outages, config_network), SCENARIO)

    line_row = {"type": "ACLineSegment", "nominal_v": 330, "area": "LT", "half_open": False, "planned": False,
                "eic": None, "description": None}
    assert rows == [
        {"grid_id": "G1", "name": "G1 name", "eic": None, "type": "SynchronousMachine", "nominal_v": 10, "area": "LT",
         "half_open": False, "planned": True, "description": "G1 outage"},
        {**line_row, "grid_id": "L2", "name": "L2 name", "eic": "E_L2"},
        {**line_row, "grid_id": "L3", "name": "L3 name", "half_open": True, "planned": True,
         "description": "L3 outage"},
        {**line_row, "grid_id": "T1", "name": "T1 name", "eic": "10T-LT-LV-1"},
    ]


# MicroGrid boundary EICs of tie lines BE-Line_3/NL-Line_1 (380 kV) and BE-Line_1/NL-Line_4
AL11_EIC, ST23_EIC = "10T-ES-PT-10004U", "10T-AT-DE-00016Z"


@pytest.fixture
def microgrid_cgm(microgrid_be_igm, microgrid_nl_igm, microgrid_boundary):
    """MicroGrid BE and NL with tie line BE-Line_3/NL-Line_1 open on both sides, and line ids by name"""
    from emf.common.helpers.opdm_objects import load_opdm_objects_to_triplets
    network = load_opdm_objects_to_triplets([microgrid_be_igm, microgrid_nl_igm, microgrid_boundary])
    ids = network.type_tableview("ACLineSegment").reset_index().set_index("IdentifiedObject.name")["ID"]
    terminals = network.type_tableview("Terminal")
    opened = terminals.index[terminals["Terminal.ConductingEquipment"].isin([ids["BE-Line_3"], ids["NL-Line_1"]])]
    network.loc[network["ID"].isin(opened) & (network["KEY"] == "ACDCTerminal.connected"), "VALUE"] = "false"
    return network, ids


@pytest.mark.parametrize("settings, expected", [
    pytest.param({}, {("BE-Line_3", "connected"), ("NL-Line_1", "connected"), ("BE-Line_1", "disconnected")},
                 id="defaults"),
    pytest.param({"OUTAGE_EXCLUDED_EICS": AL11_EIC}, {("BE-Line_3", "connected"), ("BE-Line_1", "disconnected")},
                 id="excluded-border-line-keeps-neighbour-half"),
    pytest.param({"OUTAGE_MIN_NOMINAL_V": "400"}, {("BE-Line_1", "disconnected")},
                 id="model-outage-below-min-nominal-v"),
    pytest.param({"OUTAGE_UPDATE_TSO_LIST": "TSO_WITHOUT_AREA"}, set(), id="tso-without-area"),
])
def test_outage_check_on_microgrid_matches_merger_outage_update(microgrid_cgm, monkeypatch, settings, expected):
    """Same cases and results as the merger outage update test on MicroGrid"""
    network, ids = microgrid_cgm
    for name, value in {"OUTAGE_UPDATE_TSO_LIST": "ELIA", **settings}.items():
        monkeypatch.setattr(quality_rules, name, value)
    planned = outage("BE-Line_1", eic=ST23_EIC, area="Belgium", start="2014-06-01T00:00:00Z",
                     end="2014-06-02T00:00:00Z")
    config_network = pd.DataFrame({"eic": [AL11_EIC, ST23_EIC], "mrid": [ids["BE-Line_3"], ids["BE-Line_1"]]})

    report = check_outage_inconsistencies({}, network, outages_handler([planned], config_network),
                                          {"pmd:timeHorizon": "1D", "pmd:scenarioDate": "2014-06-01T10:30:00Z"})

    assert {(item["name"], item["expected"]) for item in report["outage_inconsistencies"]} == expected


def test_only_opened_lines_are_out_on_microgrid(microgrid_cgm):
    network, ids = microgrid_cgm
    elements = quality_rules.get_model_elements(network)
    elements = elements[elements.index.isin(network.type_tableview("ACLineSegment").index.union(
        network.type_tableview("SynchronousMachine").index))]

    assert set(elements.index[elements["out"]]) == {ids["BE-Line_3"], ids["NL-Line_1"]}
    assert not elements["half_open"].any()


def test_collected_outages_on_microgrid_are_json_ready(microgrid_cgm, monkeypatch):
    """Open BE half of tie line BE-Line_3/NL-Line_1 is listed, planned BE-Line_1 still in service is not"""
    network, ids = microgrid_cgm
    monkeypatch.setattr(quality_rules, "OUTAGE_UPDATE_TSO_LIST", "ELIA")
    planned = outage("BE-Line_1", eic=ST23_EIC, area="Belgium", start="2014-06-01T00:00:00Z",
                     end="2014-06-02T00:00:00Z")
    config_network = pd.DataFrame({"eic": [ST23_EIC], "mrid": [ids["BE-Line_1"]]})

    rows = quality_rules.collect_model_outages(network, outages_handler([planned], config_network),
                                               {"pmd:timeHorizon": "1D", "pmd:scenarioDate": "2014-06-01T10:30:00Z"})

    assert json.loads(json.dumps(rows)) == [{"grid_id": ids["BE-Line_3"], "name": "BE-Line_3", "eic": AL11_EIC,
                                             "type": "ACLineSegment", "nominal_v": 380, "area": "BE",
                                             "half_open": False, "planned": False, "description": None}]


# --- line impedance

def lines_network(make_triplets, lines, with_length=True):
    """lines: [(line id, r, x, nominal voltage)]"""
    rows = []
    for line, r, x, voltage in lines:
        attributes = {"IdentifiedObject.name": f"{line} name", "ACLineSegment.r": r, "ACLineSegment.x": x,
                      "ConductingEquipment.BaseVoltage": f"bv_{voltage}"}
        if with_length:
            attributes["Conductor.length"] = 10
        rows += cim_object(line, "ACLineSegment", attributes)
    for voltage in {line[3] for line in lines}:
        rows += cim_object(f"bv_{voltage}", "BaseVoltage", {"BaseVoltage.nominalVoltage": voltage})
    return make_triplets(rows)


@pytest.mark.parametrize("r, x, error, warning", [
    (1, 10, False, False),
    (1, 30, False, True),
    (1, 60, True, False),
    (1, 0.5, False, True),
    (1, 0.05, True, False),
    (0, 10, True, False),
])
def test_line_impedance_x_r_ratio_thresholds(make_triplets, r, x, error, warning):
    network = lines_network(make_triplets, [("L1", r, x, 330)])

    report = check_line_impedance({}, network)

    assert [item["grid_id"] for item in report["impedance_errors"]] == (["L1"] if error else [])
    assert [item["grid_id"] for item in report["impedance_warnings"]] == (["L1"] if warning else [])
    assert report["impedance_check"] is (not error)


def test_line_impedance_error_details(make_triplets):
    network = lines_network(make_triplets, [("L1", 1, 60, 330), ("L2", 1, 10, 330)])

    report = check_line_impedance({}, network)

    assert report["impedance_errors"] == [{"grid_id": "L1", "name": "L1 name", "type": "ACLineSegment",
                                           "r": 1, "x": 60, "x/r_ratio": 60}]


@pytest.mark.parametrize("x", [10, -10])
def test_line_impedance_zero_resistance_is_reported_with_null_ratio(make_triplets, x):
    network = lines_network(make_triplets, [("L1", 0, x, 330)])

    report = check_line_impedance({}, network)

    assert json.loads(json.dumps(report["impedance_errors"], allow_nan=False)) == [
        {"grid_id": "L1", "name": "L1 name", "type": "ACLineSegment", "r": 0, "x": x, "x/r_ratio": None}]


@pytest.mark.parametrize("voltage, checked", [(110, True), (330, True), (35, False)])
def test_line_impedance_only_checks_110kv_and_above(make_triplets, voltage, checked):
    network = lines_network(make_triplets, [("L1", 1, 60, voltage), ("L2", 1, 10, 330)])

    report = check_line_impedance({}, network)

    assert report["impedance_check"] is (not checked)


def test_line_impedance_is_checked_without_conductor_length(make_triplets):
    network = lines_network(make_triplets, [("L1", 1, 60, 330)], with_length=False)

    report = check_line_impedance({}, network)

    assert report["impedance_check"] is False


def test_line_impedance_on_microgrid_be(microgrid_be_igm, microgrid_boundary):
    from emf.common.helpers.opdm_objects import load_opdm_objects_to_triplets
    network = load_opdm_objects_to_triplets([microgrid_be_igm, microgrid_boundary])

    report = check_line_impedance({}, network)

    # BE-Line_1: r = 2.2, x = 68.2 ohm
    assert report["impedance_check"] is True
    assert [(item["name"], item["x/r_ratio"]) for item in report["impedance_warnings"]] == [("BE-Line_1", 31.0)]


# --- line limits vs ELK ratings

def limited_line(line, limit_end_1, limit_end_2):
    rows = cim_object(line, "ACLineSegment", {"IdentifiedObject.name": f"{line} name"})
    for end, limit in ((1, limit_end_1), (2, limit_end_2)):
        terminal, limit_set = f"{line}_t{end}", f"{line}_ols{end}"
        rows += cim_object(terminal, "Terminal", {"IdentifiedObject.name": f"{line} T{end}",
                                                  "Terminal.ConductingEquipment": line})
        rows += cim_object(limit_set, "OperationalLimitSet", {"IdentifiedObject.name": f"{line} limits {end}",
                                                              "OperationalLimitSet.Terminal": terminal})
        rows += cim_object(f"{line}_patl{end}", "CurrentLimit", {"IdentifiedObject.name": "PATL",
                                                                 "CurrentLimit.value": limit,
                                                                 "OperationalLimit.OperationalLimitSet": limit_set})
    return rows


def line_ratings_handler(ratings):
    return elastic_handler({"config-line-ratings": pd.DataFrame(ratings)})


@pytest.mark.parametrize("model_limit, mismatch", [(1000, False), (1009, False), (991, False), (1020, True), (900, True)])
def test_line_limit_must_match_rating_within_one_percent(make_triplets, model_limit, mismatch):
    network = make_triplets(limited_line("L1", model_limit, model_limit) + limited_line("L2", 500, 500))
    handler = line_ratings_handler({"grid_id": ["_L1", "_L2", "_L_unknown"], "25 C": [1000.0, 500.0, 700.0],
                                    "35 C": [1.0, 1.0, 1.0]})

    report = check_line_limits({}, network, handler, limit_temperature="25 C")

    expected = [{"IdentifiedObject.name_line": "L1 name", "grid_id": "L1", "set_limit": 1000.0,
                 "CurrentLimit.value1": model_limit}] if mismatch else []
    assert report == {"line_rating_mismatch": expected, "line_rating_check": not mismatch}


def test_line_limit_is_compared_with_rating_of_given_temperature(make_triplets):
    network = make_triplets(limited_line("L1", 1000, 1000))
    handler = line_ratings_handler({"grid_id": ["_L1"], "25 C": [1000.0], "35 C": [800.0]})

    report = check_line_limits({}, network, handler, limit_temperature="35 C")

    assert report["line_rating_check"] is False
    assert report["line_rating_mismatch"][0]["set_limit"] == 800.0


def test_line_limit_check_is_not_evaluated_when_elastic_fails(make_triplets):
    network = make_triplets(limited_line("L1", 1000, 1000))
    handler = elastic_handler({"config-line-ratings": ConnectionError("elastic down")})

    report = check_line_limits({}, network, handler)

    assert report == {"line_rating_mismatch": None, "line_rating_check": None}


# --- reactive power limits

def generator_grid(make_triplets, units):
    """units: [(name, area, nominal voltage, q, min_q, max_q, connected)], q in load sign convention (SSH)"""
    rows = []
    for area in {unit[1] for unit in units}:
        rows += cim_object(f"gr_{area}", "GeographicalRegion", {"IdentifiedObject.name": area})
        rows += cim_object(f"sgr_{area}", "SubGeographicalRegion", {"IdentifiedObject.name": f"{area} region",
                                                                    "SubGeographicalRegion.Region": f"gr_{area}"})
        rows += cim_object(f"ss_{area}", "Substation", {"IdentifiedObject.name": f"{area} substation",
                                                        "Substation.Region": f"sgr_{area}"})
    for voltage in {unit[2] for unit in units}:
        rows += cim_object(f"bv_{voltage}", "BaseVoltage", {"BaseVoltage.nominalVoltage": voltage})
    for name, area, voltage, q, min_q, max_q, connected in units:
        rows += cim_object(f"vl_{name}", "VoltageLevel", {"IdentifiedObject.name": f"{name} VL",
                                                          "VoltageLevel.Substation": f"ss_{area}",
                                                          "VoltageLevel.BaseVoltage": f"bv_{voltage}"})
        rows += cim_object(f"cn_{name}", "ConnectivityNode", {"IdentifiedObject.name": f"{name} node",
                                                              "ConnectivityNode.ConnectivityNodeContainer": f"vl_{name}"})
        rows += cim_object(f"sm_{name}", "SynchronousMachine", {"IdentifiedObject.name": name, "RotatingMachine.q": q,
                                                                "SynchronousMachine.minQ": min_q,
                                                                "SynchronousMachine.maxQ": max_q})
        rows += cim_object(f"t_{name}", "Terminal", {"IdentifiedObject.name": f"{name} T1",
                                                     "Terminal.ConductingEquipment": f"sm_{name}",
                                                     "Terminal.ConnectivityNode": f"cn_{name}",
                                                     "ACDCTerminal.connected": str(connected).lower()})
    return make_triplets(rows)


def test_reactive_power_violations_exclude_pl_low_voltage_and_disconnected_units(make_triplets):
    # symmetric limits and large deviations, so the result does not depend on the q sign convention
    network = generator_grid(make_triplets, [
        ("G_VIOLATION", "LT", 330, -150, -100, 100, True),
        ("G_OK", "LT", 330, -20, -100, 100, True),
        ("G_PL", "PL", 330, -500, -100, 100, True),
        ("G_10KV", "LT", 10, -150, -100, 100, True),
        ("G_OFF", "LT", 330, -500, -100, 100, False),
    ])

    report = check_reactive_power_limits({}, network)

    assert [item["name"] for item in report["q_limit_errors"]] == ["G_VIOLATION"]
    assert report["q_limit_errors"][0]["area"] == "LT"
    assert report["sum_min_q_limit"] == -300
    assert report["sum_max_q_limit"] == 300
    assert not report["reactive_power_check"]


def test_reactive_power_check_passes_within_limits(make_triplets):
    network = generator_grid(make_triplets, [("G1", "LT", 330, -20, -100, 100, True),
                                             ("G2", "LV", 330, 10, -100, 100, True)])

    report = check_reactive_power_limits({}, network)

    assert report["q_limit_errors"] == []
    assert report["reactive_power_check"]


@pytest.mark.xfail(strict=True, raises=AssertionError,
                   reason="RotatingMachine.q (load sign convention) is compared with minQ/maxQ (generator convention) "
                          "without negation, QoCDC GenReactivePowerInfeedLim")
@pytest.mark.parametrize("q, violation", [(-80, False), (50, True)],
                         ids=["producing-80-within-limits", "absorbing-50-below-min-q"])
def test_reactive_power_limits_use_generator_sign_convention(make_triplets, q, violation):
    network = generator_grid(make_triplets, [("G1", "LT", 330, q, -30, 100, True)])

    report = check_reactive_power_limits({}, network)

    assert [item["name"] for item in report["q_limit_errors"]] == (["G1"] if violation else [])
    assert bool(report["reactive_power_check"]) is (not violation)


def test_reactive_power_check_is_not_evaluated_without_regions(make_triplets):
    network = generator_grid(make_triplets, [("G1", "LT", 330, -20, -100, 100, True)])
    network = network[~network["ID"].str.startswith("gr_")]

    report = check_reactive_power_limits({}, network)

    assert report["reactive_power_check"] is None
    assert report["q_limit_errors"] is None


@pytest.mark.xfail(strict=True, raises=AssertionError,
                   reason="set_quality_flag checks flags with 'is True', the numpy bool of reactive_power_check rates bad")
def test_passing_reactive_power_check_rates_model_good(make_triplets):
    network = generator_grid(make_triplets, [("G1", "LT", 330, -20, -100, 100, True)])
    report = check_reactive_power_limits({}, network)

    report = set_quality_flag(report, "CGM", {"cgm_rule_set": ["reactive_power"]})

    assert report["quality"] == "good"
