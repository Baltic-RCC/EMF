import pandas as pd
import numpy as np
import networkx as nx
import config
import logging
import json
from emf.common.config_parser import parse_app_properties
from emf.common.helpers.statistics import get_tieflow_data, type_tableview_merge

logger = logging.getLogger(__name__)
parse_app_properties(caller_globals=globals(), path=config.paths.model_quality.model_quality)

# Equipment that does not keep a node live on its own
PASSIVE_EQUIPMENT = ('LinearShuntCompensator', 'NonlinearShuntCompensator', 'StaticVarCompensator', 'BusbarSection',
                     'Junction', 'GroundDisconnector', 'Ground', 'PetersenCoil', 'EquivalentShunt')


def get_uap_outages_from_scenario_time(handler, time_horizon: str, model_timestamp: str, eic_mrid_map: pd.DataFrame,
                                       index: str = UAP_OUTAGES_ELK_INDEX) -> pd.DataFrame:
    """Latest UAP outages active at model timestamp, selected as in merger outage update"""
    if time_horizon == 'MO':
        merge_type = "Month"
    elif time_horizon == 'YR':
        merge_type = "Year"
    else:
        merge_type = "Week"

    response = handler.elastic_service.client.search(index=index, size=1,
                                                     query={"bool": {"must": [{"match": {"Merge": merge_type}}]}},
                                                     sort=[{"reportParsedDate": {"order": "desc"}}],
                                                     fields=["reportParsedDate"])
    last_uap_version = response['hits']['hits'][0]['fields']['reportParsedDate'][0]
    logger.info(f"Retrieving outages from ELK index '{index}': {merge_type} UAP parsed at {last_uap_version}")

    query = {"bool": {"must": [{"match": {"reportParsedDate": last_uap_version}}, {"match": {"Merge": merge_type}}]}}
    outages = handler.elastic_service.get_docs_by_query(index=index, query=query, size=10000, return_df=True)
    outages = outages[outages['asset_type'] != "PROD"].copy()

    # Outage mRID, mapped by EIC where missing
    lookup = eic_mrid_map.set_index('eic')['mrid'].str.lstrip('_')
    outages['mrid'] = outages['mrid'].replace("None", pd.NA).str.lstrip('_').fillna(outages['eic'].map(lookup))

    scenario_time = pd.to_datetime(model_timestamp, utc=True)
    active = ((pd.to_datetime(outages['start_date'], utc=True) <= scenario_time) &
              (pd.to_datetime(outages['end_date'], utc=True) >= scenario_time))

    return outages[active]


def get_model_elements(network) -> pd.DataFrame:
    """Connection state of conducting equipment as pypowsybl bus-breaker import sees it, with nominal voltage and
    country of its model side. A line at a boundary node is connected only when both of its ends are.
    out / half_open: all / some ends dead, for open terminals and open breakers alike. An end is dead when its terminal
    is disconnected, its node has no path to a boundary node, or its node holds nothing else that keeps it live.
    A line at a boundary node is out when any end is dead"""
    terminals = network.type_tableview('Terminal')
    nodes = network.type_tableview('TopologicalNode')
    boundary_nodes = nodes.index[nodes['TopologicalNode.boundaryPoint'] == 'true']
    at_boundary = terminals['Terminal.TopologicalNode'].isin(boundary_nodes)

    # Live terminals join their nodes into islands, an island is energized when it reaches a boundary node
    equipment, node = terminals['Terminal.ConductingEquipment'], terminals['Terminal.TopologicalNode']
    switches = network[network['KEY'] == 'Switch.open']
    open_switches = switches.loc[switches['VALUE'].str.lower() == 'true', 'ID']
    live = (terminals['ACDCTerminal.connected'].str.lower().eq('true').fillna(False).astype(bool) & node.notna() &
            ~equipment.isin(open_switches))
    graph = nx.from_edgelist(zip(node[live], node[live].groupby(equipment[live]).transform('first')))
    boundary = set(boundary_nodes)
    # A self-supplied part of the grid without boundary points counts as dead
    energized = set().union(*(island for island in nx.connected_components(graph) if not boundary.isdisjoint(island)))

    # Equipment keeps its nodes live when it joins two nodes or is a single-terminal unit, load or injection
    types = network[network['KEY'] == 'Type'].drop_duplicates('ID').set_index('ID')['VALUE']
    joins = node[live].groupby(equipment[live]).nunique().gt(1)
    single = equipment.value_counts().reindex(joins.index).eq(1)
    keeps_live = (joins | single) & ~joins.index.map(types).isin(PASSIVE_EQUIPMENT)
    supporting = live & equipment.isin(keeps_live[keeps_live].index)
    others = node.map(equipment[supporting].groupby(node[supporting]).nunique()).fillna(0) - supporting.astype(int)
    dead = ~live | ~node.isin(energized) | (others.le(0) & ~at_boundary)

    elements = pd.DataFrame({
        'grid_id': terminals['Terminal.ConductingEquipment'],
        'connected': terminals['ACDCTerminal.connected'].str.lower() == 'true',
        'dead': dead,
        'boundary_node': terminals['Terminal.TopologicalNode'].where(at_boundary),
        'model_node': terminals['Terminal.TopologicalNode'].mask(at_boundary),
    }).groupby('grid_id').agg(all_connected=('connected', 'all'), any_connected=('connected', 'any'),
                              out=('dead', 'all'), half_open=('dead', 'any'),
                              boundary_node=('boundary_node', 'first'), model_node=('model_node', 'first'))
    elements['any_connected'] &= elements['all_connected'] | elements['boundary_node'].isna()
    elements['out'] |= elements['half_open'] & elements['boundary_node'].notna()
    elements['half_open'] &= ~elements['out']

    elements['nominal_v'] = elements['model_node'].map(nodes['TopologicalNode.BaseVoltage']).map(
        network.type_tableview('BaseVoltage')['BaseVoltage.nominalVoltage'])
    elements['country'] = (elements['model_node'].map(nodes['TopologicalNode.ConnectivityNodeContainer'])
                           .map(network.type_tableview('VoltageLevel')['VoltageLevel.Substation'])
                           .map(network.type_tableview('Substation')['Substation.Region'])
                           .map(network.type_tableview('SubGeographicalRegion')['SubGeographicalRegion.Region'])
                           .map(network.type_tableview('GeographicalRegion')['IdentifiedObject.name']))
    elements['boundary_eic'] = elements['boundary_node'].map(nodes['IdentifiedObject.energyIdentCodeEic'])

    return elements


def check_generator_quality(report, network):
    # Check Kruonis and Riga TEC generators
    generators = network.type_tableview('SynchronousMachine').rename_axis('Terminal').reset_index()
    kruonis_generators = generators[generators['IdentifiedObject.name'].str.contains('KHAE_G')]
    rtec_generators = generators[generators['IdentifiedObject.name'].str.contains('RTEC')]

    if not kruonis_generators.empty:
        kruonis_total_p = kruonis_generators['RotatingMachine.p'].abs().sum()
        gen_count1 = kruonis_generators[kruonis_generators['RotatingMachine.p'].abs() > 0].shape[0]
        flag1 = gen_count1 < 3
        report.update({"kruonis_generators": gen_count1, "kruonis_check": flag1, "kruonis_total_p": kruonis_total_p})
    else:
        report.update({"kruonis_generators": None, "kruonis_check": None, "kruonis_total_p": None})
    if not rtec_generators.empty:
        rtec_total_p = rtec_generators['RotatingMachine.p'].abs().sum()
        gen_count2 = rtec_generators[rtec_generators['RotatingMachine.p'].abs() > 0.00001].shape[0]
        flag2 = gen_count2 < 3
        report.update({"rtec_generators": gen_count2, "rtec_check": flag2, "rtec_total_p": rtec_total_p})
    else:
        report.update({"rtec_generators": None, "rtec_check": None, "rtec_total_p": None})

    return report


def check_lt_pl_crossborder(report, network, border_limit, tieflow_data=None):
    # Check LT-PL crossborder flow
    try:
        if tieflow_data is None or tieflow_data.empty:
            tieflow_data = get_tieflow_data(network)
        tie_flows = tieflow_data[tieflow_data['cross_border'] == 'LT-PL']
        tie_flows = tie_flows[tie_flows['IdentifiedObject.name_TieFlow'] == 'LT']
        tie_flow_1 = tie_flows[tie_flows['IdentifiedObject.shortName_EquivalentInjection'] == 'XEL_AL11']
        tie_flow_2 = tie_flows[tie_flows['IdentifiedObject.shortName_EquivalentInjection'] == 'XEL_AL12']
        tie_flow = float((tie_flow_1['SvPowerFlow.p'].iloc[0] + tie_flow_2['SvPowerFlow.p'].iloc[0]) / 2)
        report.update({"lt_pl_flow": tie_flow, "lt_pl_xborder_check": abs(tie_flow) < float(border_limit)})
    except Exception as error:
        logger.error(f"Failed to check LT-PL crossborder flow: {error}", exc_info=True)
        report.update({"lt_pl_flow": None, "lt_pl_xborder_check": None})

    return report

def check_crossborder_inconsistencies(report, network):
    # Check cross-border line inconsistencies
    try:
        connectivity_nodes = type_tableview_merge(network, "ControlArea<-TieFlow->Terminal->ConnectivityNode")
        boundary_nodes = connectivity_nodes[connectivity_nodes['ConnectivityNode.boundaryPoint'] == "true"]

        tso_list = CROSSBORDER_CHECK_TSO_LIST.split(',')
        ba_boundary_nodes = boundary_nodes[boundary_nodes['ConnectivityNode.fromEndNameTso'].isin(tso_list) &
                                           boundary_nodes['ConnectivityNode.toEndNameTso'].isin(tso_list)]

        line_terminals = ba_boundary_nodes.merge(network.type_tableview("ACLineSegment"),
                                                 left_on="Terminal.ConductingEquipment",
                                                 right_on="ID",
                                                 suffixes=("", "_Line"))

        line_terminals = line_terminals.rename(columns={'ACDCTerminal.connected': 'connected',
                                                        "IdentifiedObject.name_TieFlow": 'country',
                                                        "IdentifiedObject.name_Line": 'name'})

        line_terminals['connected'] = line_terminals['connected'].map({"true": True, 'false': False})

        inconsistency_group = line_terminals.groupby('IdentifiedObject.name')['connected'].nunique().loc[
            lambda x: x > 1].index
        inconsistencies = [
            {
                "xb_key": key,
                "lines": group[['country', 'name', 'connected']].to_dict('records')
            }
            for key, group in line_terminals[line_terminals['IdentifiedObject.name'].isin(inconsistency_group)].groupby(
                'IdentifiedObject.name')
        ]

        report.update(
            {"xborder_inconsistencies": inconsistencies, "xborder_consistency_check": len(inconsistencies) < 1})
    except Exception as error:
        logger.error(f"Failed to check crossborder inconsistencies: {error}", exc_info=True)
        report.update({"xborder_inconsistencies": None, "xborder_consistency_check": None})

    return report


def check_outage_inconsistencies(report, network, handler, model_metadata):
    try:
        critical_elements = handler.elastic_service.get_docs_by_query(index='config-network', query={"match_all": {}},
                                                                 size=10000, return_df=True)
        # UAP area name and model country code per outage TSO
        outage_tsos = [tso.strip() for tso in OUTAGE_UPDATE_TSO_LIST.split(",") if tso.strip()]
        tso_areas = {area['party.name']: (area['area.name'], area['area.code'])
                     for area in json.load(config.paths.cgm_worker.config_areas_mapping)
                     if area.get('party.name') in outage_tsos}
        outage_areas, model_outage_areas = map(list, zip(*[tso_areas.get(tso, (tso, tso)) for tso in outage_tsos]))
        outages = get_uap_outages_from_scenario_time(handler, time_horizon=model_metadata['pmd:timeHorizon'],
                                                     model_timestamp=model_metadata['pmd:scenarioDate'],
                                                     eic_mrid_map=critical_elements)

        critical_elements['mrid'] = critical_elements['mrid'].str.lstrip('_')
        excluded_eics = [eic.strip() for eic in OUTAGE_EXCLUDED_EICS.split(",") if eic.strip()]
        ignored_unmapped_eics = [eic.strip() for eic in OUTAGE_IGNORED_UNMAPPED_EICS.split(",") if eic.strip()]

        unmapped_outages = outages[outages['mrid'].isna() & ~outages['eic'].isin(ignored_unmapped_eics)]
        unmapped_area_outages = unmapped_outages[unmapped_outages['Area'].isin(outage_areas)]
        if not unmapped_area_outages.empty:
            logger.warning(f"Unable to map following outage mRIDs: {unmapped_area_outages['name'].values}")
        planned_outages = outages[outages['Area'].isin(outage_areas) & outages['mrid'].notna()].drop_duplicates('mrid')

        # Out or half-open lines, boundary lines and generators to be reconnected, as in merger outage update
        elements = get_model_elements(network)
        lines = network.type_tableview('ACLineSegment')
        names = pd.concat([lines['IdentifiedObject.name'],
                           network.type_tableview('SynchronousMachine')['IdentifiedObject.name']])
        model_outages = elements[elements.index.isin(names.index) & (elements['out'] | elements['half_open']) &
                                 (elements['nominal_v'] >= float(OUTAGE_MIN_NOMINAL_V))]
        in_outage_areas = model_outages['country'].isin(model_outage_areas)
        reconnect = model_outages[in_outage_areas & model_outages.index.isin(critical_elements['mrid'])]

        # Open halves of paired tie lines with open local half, unless neighbour half is in outage or unverifiable
        boundary_lines = elements[elements.index.isin(lines.index) & elements['boundary_node'].notna()]
        paired_nodes = boundary_lines['boundary_node'].value_counts().loc[lambda count: count == 2].index
        local_lines = model_outages[in_outage_areas & model_outages['boundary_node'].isin(paired_nodes) &
                                    ~model_outages['boundary_eic'].isin(excluded_eics)]
        tie_line_halves = model_outages[model_outages['boundary_node'].isin(local_lines['boundary_node'])]
        neighbour_in_outage = (~tie_line_halves['country'].isin(model_outage_areas) &
                               (tie_line_halves.index.isin(outages['mrid']) |
                                tie_line_halves['boundary_eic'].isin(unmapped_outages['eic'].dropna())))
        reconnect = pd.concat([reconnect, tie_line_halves[~neighbour_in_outage]])
        reconnect = reconnect[~reconnect.index.duplicated() & ~reconnect.index.isin(planned_outages['mrid'])]
        eics = critical_elements.drop_duplicates('mrid').set_index('mrid')['eic']
        reconnect = reconnect.assign(name=names.reindex(reconnect.index),
                                     eic=eics.reindex(reconnect.index).fillna(reconnect['boundary_eic']))

        # Planned outage is applied when the element is out, by open terminals or open breakers
        planned_connected = planned_outages['mrid'].map(~elements['out'])
        disconnect = planned_outages[planned_connected.eq(True)].rename(columns={'mrid': 'grid_id'})
        not_in_model = planned_outages[planned_connected.isna()]

        inconsistencies = pd.concat([reconnect.reset_index()[['name', 'grid_id', 'eic']].assign(expected='connected'),
                                     disconnect[['name', 'grid_id', 'eic']].assign(expected='disconnected')])
        unmapped = pd.concat([unmapped_area_outages, not_in_model]).rename(columns={'mrid': 'grid_id'})[
            ['name', 'grid_id', 'eic']]
        inconsistencies = inconsistencies.astype(object).where(inconsistencies.notna(), None).to_dict('records')
        unmapped = unmapped.astype(object).where(unmapped.notna(), None).to_dict('records')

        report.update({"outage_inconsistencies": inconsistencies, "outage_unmapped": unmapped,
                       "outage_check": not inconsistencies and not unmapped})
    except Exception as error:
        logger.error(f"Failed to check outage inconsistencies: {error}", exc_info=True)
        report.update({"outage_inconsistencies": None, "outage_unmapped": None, "outage_check": None})

    return report


def collect_model_outages(network: pd.DataFrame, handler, model_metadata: dict) -> list[dict]:
    """Out or half-open lines from OUTAGE_MIN_NOMINAL_V and units in active UAP outages, in outage TSO areas"""
    critical_elements = handler.elastic_service.get_docs_by_query(index='config-network', query={"match_all": {}},
                                                                  size=10000, return_df=True)
    outages = get_uap_outages_from_scenario_time(handler, time_horizon=model_metadata['pmd:timeHorizon'],
                                                 model_timestamp=model_metadata['pmd:scenarioDate'],
                                                 eic_mrid_map=critical_elements)
    critical_elements['mrid'] = critical_elements['mrid'].str.lstrip('_')
    outage_tsos = [tso.strip() for tso in OUTAGE_UPDATE_TSO_LIST.split(",") if tso.strip()]
    areas = [area['area.code'] for area in json.load(config.paths.cgm_worker.config_areas_mapping)
             if area.get('party.name') in outage_tsos]
    excluded_eics = [eic.strip() for eic in OUTAGE_EXCLUDED_EICS.split(",") if eic.strip()]

    elements = get_model_elements(network)
    lines = network.type_tableview('ACLineSegment')
    machines = network.type_tableview('SynchronousMachine')
    planned = elements.index.isin(outages['mrid'])
    selected = ((elements.index.isin(lines.index) & (elements['nominal_v'] >= float(OUTAGE_MIN_NOMINAL_V))) |
                (elements.index.isin(machines.index) & planned))
    elements = elements[selected & (elements['out'] | elements['half_open']) & elements['country'].isin(areas) &
                        ~elements['boundary_eic'].isin(excluded_eics)]

    names = pd.concat([lines['IdentifiedObject.name'], machines['IdentifiedObject.name']])
    eics = critical_elements.drop_duplicates('mrid').set_index('mrid')['eic']
    descriptions = outages.dropna(subset=['mrid']).drop_duplicates('mrid').set_index('mrid')['name']
    rows = pd.DataFrame({
        'name': names.reindex(elements.index),
        'eic': eics.reindex(elements.index).fillna(elements['boundary_eic']),
        'type': np.where(elements.index.isin(lines.index), 'ACLineSegment', 'SynchronousMachine'),
        'nominal_v': elements['nominal_v'],
        'area': elements['country'],
        'half_open': elements['half_open'],
        'planned': elements.index.isin(outages['mrid']),
        'description': descriptions.reindex(elements.index),
    }).rename_axis('grid_id').reset_index()

    return rows.astype(object).where(rows.notna(), None).to_dict('records')


def check_line_impedance(report, network):
    try:
        lines = type_tableview_merge(network, "ACLineSegment").rename(columns={'ACLineSegment.r': 'r',
                                                                                  'ACLineSegment.x': 'x',
                                                                                  'ConductingEquipment.BaseVoltage': 'BaseVoltage'
                                                                                  })
        # transformers = type_tableview_merge(network, "PowerTransformerEnd").rename(columns={'PowerTransformerEnd.r': 'r',
        #                                                                                       'PowerTransformerEnd.x': 'x',
        #                                                                                        'TransformerEnd.BaseVoltage': 'BaseVoltage'})
        # transformers['Conductor.length'] = 1
        # elements = pd.concat([lines, transformers], axis=0, ignore_index=True)

        elements = lines.merge(type_tableview_merge(network, "BaseVoltage").rename(columns={'ID': 'Id'})[
                                   ['Id', 'BaseVoltage.nominalVoltage']],
                               left_on='BaseVoltage', right_on='Id')
        elements = elements[elements['BaseVoltage.nominalVoltage'] >= 110]
        elements['x/r_ratio'] = elements['x'] / elements['r']

        impedance_data = elements.rename(columns={'ID': 'grid_id', 'Type': 'type', 'IdentifiedObject.name': 'name'})

        impedance_errors = impedance_data[(impedance_data['x/r_ratio'] == np.inf) | (impedance_data['x/r_ratio'] > 50) |
                                          (impedance_data['x/r_ratio'] < 0.1)]
        impedance_warnings = impedance_data[(impedance_data['x/r_ratio'] < 1) | (impedance_data['x/r_ratio'] > 20)]
        impedance_warnings = pd.concat([impedance_errors, impedance_warnings]).drop_duplicates(keep=False)
        if not impedance_errors.empty:
            impedance_bool = False
            # Elasticsearch rejects Infinity: lines with r = 0 get a null ratio
            impedance_error_dict = impedance_errors[['grid_id', 'name', 'type', 'r', 'x', 'x/r_ratio']].replace(
                [np.inf, -np.inf], None).to_dict(orient='records')
        else:
            impedance_bool = True
            impedance_error_dict = []
        if not impedance_warnings.empty:
            impedance_warning_dict = impedance_warnings[['grid_id', 'name', 'type', 'r', 'x', 'x/r_ratio']].to_dict(
                orient='records')
        else:
            impedance_warning_dict = []
        report.update({"impedance_errors": impedance_error_dict, "impedance_warnings": impedance_warning_dict,
                       "impedance_check": impedance_bool})
    except Exception as error:
        logger.error(f"Failed to calculate impedance: {error}", exc_info=True)
        report.update({"impedance_errors": None, "impedance_warnings": None, "impedance_check": None})

    return report


def check_line_limits(report, network, handler, limit_temperature='25 C'):

    try:
        terminals = type_tableview_merge(network, "OperationalLimitSet->Terminal")
        line_segments = type_tableview_merge(network, "ACLineSegment")
        terminals = terminals.merge(line_segments, left_on='Terminal.ConductingEquipment', right_on='ID')
        current_limits = type_tableview_merge(network, "CurrentLimit")
        terminals = terminals.merge(current_limits, right_on='OperationalLimit.OperationalLimitSet',
                                    left_on='ID_OperationalLimitSet', suffixes=('_line', '_limit'))

        line_ratings = handler.elastic_service.get_docs_by_query(index='config-line-ratings',
                                                                 query={"match_all": {}}, size=10000, return_df=True)
        line_ratings['grid_id'] = line_ratings['grid_id'].str.lstrip('_')
        line_ratings = line_ratings.merge(terminals, left_on='grid_id', right_on='ID_line')

        limit_values = (line_ratings.groupby('grid_id')['CurrentLimit.value'].agg(['first', 'last'])
                        .rename(columns={'first': 'CurrentLimit.value1', 'last': 'CurrentLimit.value2'}))
        line_ratings = line_ratings.drop_duplicates(subset='grid_id', keep='first').drop(['CurrentLimit.value'], axis=1)

        result_df = line_ratings.merge(limit_values, left_on='grid_id', right_index=True)
        result_df['flag'] = (result_df['CurrentLimit.value1'] - result_df[limit_temperature]).abs() / result_df[limit_temperature] > 0.01
        result_df = result_df.rename(columns={limit_temperature: 'set_limit'})

        line_rating_mismatch =  result_df[result_df['flag']][['IdentifiedObject.name_line', 'grid_id', 'set_limit',
                                             'CurrentLimit.value1']].to_dict('records')
        report.update(
            {"line_rating_mismatch": line_rating_mismatch, "line_rating_check": not bool(line_rating_mismatch)})
    except Exception as error:
        logger.error(f"Failed to check line limits: {error}", exc_info=True)
        report.update({"line_rating_mismatch": None, "line_rating_check": None})

    return report


def check_reactive_power_limits(report, network):

    try:
        terminals = network.type_tableview('Terminal').reset_index()
        gen_terminals = terminals.merge(network.type_tableview("SynchronousMachine"),
                                                 left_on="Terminal.ConductingEquipment",
                                                 right_on="ID",
                                                 suffixes=("", "_Gen"))

        gen_on = gen_terminals[gen_terminals['ACDCTerminal.connected'] == 'true']

        areas = network.type_tableview('GeographicalRegion').reset_index()
        regions = network.type_tableview('SubGeographicalRegion').reset_index()
        substations = network.type_tableview('Substation').reset_index()
        voltage_levels = type_tableview_merge(network, "VoltageLevel->BaseVoltage")
        nodes = network.type_tableview('ConnectivityNode').reset_index()

        area_id = regions.merge(areas, left_on='SubGeographicalRegion.Region', right_on='ID', suffixes=("", "_Area"))[
            ['ID', 'IdentifiedObject.name_Area']]
        substation_id = substations.merge(area_id, left_on='Substation.Region', right_on='ID', suffixes=("", "_Region"))

        voltage_id = voltage_levels.merge(substation_id, left_on='VoltageLevel.Substation', right_on='ID',
                                          suffixes=("", "Substation"))
        node_id = nodes.merge(voltage_id, left_on='ConnectivityNode.ConnectivityNodeContainer', right_on='ID_VoltageLevel',
                              suffixes=("", "_Voltage"))
        gen_full = gen_on.merge(node_id, left_on='Terminal.ConnectivityNode', right_on='ID', suffixes=("", "_Node"))
        gen_filtered = gen_full[gen_full['IdentifiedObject.name_Area'] != 'PL']

        total_max_q_limtis = gen_filtered['SynchronousMachine.maxQ'].sum()
        total_min_q_limtis = gen_filtered['SynchronousMachine.minQ'].sum()
        total_q = gen_filtered['RotatingMachine.q'].sum()

        violations = gen_filtered[(gen_filtered['RotatingMachine.q'] < gen_filtered['SynchronousMachine.minQ']) |
                                  (gen_filtered['RotatingMachine.q'] > gen_filtered['SynchronousMachine.maxQ'])]

        violations_filtered = violations[violations['BaseVoltage.nominalVoltage'] >= 110]

        violations_filtered = violations_filtered.rename(columns={
            'RotatingMachine.q': 'q', 'SynchronousMachine.minQ': 'min_q',
            'SynchronousMachine.maxQ': 'max_q', 'IdentifiedObject.name_Gen': 'name',
            'IdentifiedObject.name_Area': 'area'})

        violations_list = violations_filtered[['name', 'q', 'min_q', 'max_q', 'area']].to_dict('records')

        flag = total_min_q_limtis < total_q < total_max_q_limtis

        report.update({"total_area_q": total_q, "sum_max_q_limit": total_max_q_limtis,
                       "sum_min_q_limit": total_min_q_limtis, "reactive_power_check": flag,
                       "q_limit_errors": violations_list})

    except Exception as error:
        logger.error(f"Failed to check reactive power limits: {error}", exc_info=True)
        report.update({"total_area_q": None, "sum_max_q_limit": None,
                       "sum_min_q_limit": None, "reactive_power_check": None,
                       "q_limit_errors": None})

    return report
