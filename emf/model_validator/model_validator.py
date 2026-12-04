import logging
import pandas as pd
import polars as pl
import config
import json
import time
import math
import pypowsybl as pp
import uuid
import ctypes
import sys
import triplets
from emf.common.config_parser import parse_app_properties
from emf.common.integrations import elastic, minio_api, edx
from emf.common.integrations.object_storage import models
from emf.common.loadflow_tool import loadflow_settings, settings_manager
from emf.common.helpers.opdm_objects import load_opdm_objects_to_triplets, clean_data_from_opdm_objects
from emf.common.helpers.loadflow import load_network_model
from emf.common.helpers.utils import attr_to_dict
from emf.common.helpers.cgmes import export_to_cgmes_zip
from emf.model_validator import validator_functions
from emf.common.decorators import performance_counter
from emf.model_validator.validator_functions import get_ac_net_position, get_sum_of_loads

logger = logging.getLogger(__name__)

parse_app_properties(caller_globals=globals(), path=config.paths.model_validator.model_validator)


class PreLFValidator:

    def __init__(self, network: pl.DataFrame):
        self.network = network
        self.report = {'pre_validations': {}}

    def validate_non_retained_switches(self):
        non_retained_switched_valid = True
        violated_switches = validator_functions.check_not_retained_switches_between_nodes(original_data=self.network)[1]
        if violated_switches:
            non_retained_switched_valid = False
        self.report['pre_validations']['non_retained_switches'] = non_retained_switched_valid

    def validate_kirchhoff_first_law(self):
        # TODO - currently this is not used in pre-validation, but it might be useful to have it here
        violated_nodes = validator_functions.get_nodes_against_kirchhoff_first_law(original_models=self.network)
        kirchhoff_first_law_valid = True if violated_nodes.empty else False
        self.report['pre_validations']['kirchhoff_first_law'] = kirchhoff_first_law_valid

    def run_validation(self):
        if json.loads(CHECK_NON_RETAINED_SWITCHES.lower()):
            self.validate_non_retained_switches()


class PostLFValidator:

    def __init__(self, network: pp.network, network_triplets: pl.DataFrame):
        self.network = network
        self.network_triplets = network_triplets
        self.loadflow_parameters = getattr(loadflow_settings, VALIDATION_LOAD_FLOW_SETTINGS)
        self.report = {'validations': {}, 'warnings': {}}

    def validate_loadflow(self):
        """Validate load flow convergence"""
        # Set starting point of lf settings priority list
        if json.loads(ENABLE_DYNAMIC_VALIDATION_SETTINGS.lower()):
            settings_list = [param.strip() for param in VALIDATION_LOAD_FLOW_SETTINGS_PRIORITY.split(",")]
            settings_priority = next((i for i, value in enumerate(settings_list) if value == VALIDATION_LOAD_FLOW_SETTINGS), None)
            settings_list = settings_list[settings_priority:]
        else:
            settings_list = [VALIDATION_LOAD_FLOW_SETTINGS]

        # Run loadflow, relaxing settings after each diverging result
        for lf_settings in settings_list:
            loadflow_parameters = settings_manager.LoadflowSettingsManager(settings_keyword=lf_settings).build_pypowsybl_parameters()
            logger.info(f"Solving loadflow with settings: {lf_settings}")
            # loadflow_report = pp.report.Reporter()
            loadflow_result = pp.loadflow.run_ac(network=self.network,
                                                 parameters=loadflow_parameters,
                                                 # reporter=loadflow_report,
                                                 )

            if loadflow_result[0].status_text == 'Converged':
                break
            else:
                logger.warning(f"Failed to solve loadflow with settings: {lf_settings}")

        # Parsing aggregated results
        self.report['components'] = len(loadflow_result)
        self.report['solved_components'] = len(loadflow_result)  # TODO
        self.report['converged_components'] = len([res for res in loadflow_result if res.status_text == 'Converged'])

        # Components results
        # TODO currently storing only main island results
        main_component = loadflow_result[0]
        component_results = attr_to_dict(main_component)
        logger.info(f"Loadflow status: {main_component.status.name} [settings: {lf_settings}]")
        component_results['status'] = component_results.get('status').value
        component_results['distributed_active_power'] = 0.0 if math.isnan(component_results['distributed_active_power'])\
            else component_results['distributed_active_power']
        self.report['loadflow'] = component_results

        # Validation status
        self.report['loadflow_parameters'] = lf_settings
        self.report['validations']['loadflow'] = True if main_component.status.value == 0 else False

    def validate_slack_mismatch(self, limit: float = 0.1) -> None:
        """Warns if slack mismatch exceeds QoCDC SV_INJECTION_LIMIT (IGMConvergence), does not affect validity"""
        slack_bus_results = self.report['loadflow']['slack_bus_results']
        slack_mismatch_valid = all(abs(slack['active_power_mismatch']) <= limit for slack in slack_bus_results)
        if not slack_mismatch_valid:
            logger.warning(f"Slack mismatch exceeds {limit} MW: {slack_bus_results}")
        self.report['warnings']['slack_mismatch'] = slack_mismatch_valid

    def validate_network_elements(self):
        """Run all network element validations"""
        validations = list(set(attr_to_dict(pp._pypowsybl.ValidationType).keys()) - set(["ALL", "name", "value"]))
        _status = {}
        for validation in validations:
            validation_type = getattr(pp._pypowsybl.ValidationType, validation)
            if validation == 'SHUNTS' and (self.network.get_shunt_compensators(attributes=['model_type'])['model_type'] == 'NON_LINEAR').any():
                logger.info(f"Skipping {validation_type} validation: non-linear shunts not supported by pypowsybl")
                continue
            logger.info(f"Running validation: {validation_type}")
            try:
                # TODO figure out how to store full validation results if needed. Currently only status is taken
                _status[validation] = pp.loadflow.run_validation(network=self.network,
                                                                 validation_types=[validation_type]).valid.__bool__()
            except Exception as error:
                logger.warning(f"Failed {validation_type} validation with error: {error}")
                continue
        self.report['element_validation'] = _status

    def validate_kirchhoff_first_law(self):
        """Validates possible Kirchhoff first law errors after loadflow"""
        # Export SV profile and check it for Kirchhoff 1st law
        export_parameters = {"iidm.export.cgmes.profiles": 'SV'}
        bytes_object = self.network.save_to_binary_buffer(format="CGMES", parameters=export_parameters)
        bytes_object.name = f"{uuid.uuid4()}.zip"

        # Load SV data
        sv_data = pd.read_RDF([bytes_object])

        # Check violations after loadflow
        violated_nodes = validator_functions.get_nodes_against_kirchhoff_first_law(original_models=self.network_triplets,
                                                                                   cgm_sv_data=sv_data,
                                                                                   nodes_only=True,
                                                                                   consider_sv_injection=True)
        kirchhoff_first_law_valid = True if violated_nodes.empty else False
        self.report['validations']['kirchhoff_first_law'] = kirchhoff_first_law_valid

    def run_validation(self):
        self.validate_loadflow()
        self.validate_slack_mismatch()
        self.validate_network_elements()
        if json.loads(CHECK_KIRCHHOFF_FIRST_LAW.lower()):
            self.validate_kirchhoff_first_law()


class TemporaryPreMergeModifications:
    """Run pre-processing modification important for successful merge process"""
    # TODO needs to keep in mind that this is meant as temporary fixes and needs to be revised often
    def __init__(self, network: pl.DataFrame, tso: str):
        self.network = network
        self.tso = tso
        self.report = {'modification': {}}

    def update_header_from_file_name(self):
        self.report['modification']['header_from_file_name'] = False
        # Update only header and label rows, then append the added header rows to the whole model
        header_ids = self.network.filter((pl.col('KEY') == 'Type') & (pl.col('VALUE') == 'FullModel'))['ID'].to_list()
        header = self.network.filter(pl.col('ID').is_in(header_ids) | (pl.col('KEY') == 'label'))
        modified_header = triplets.cgmes_tools.update_FullModel_from_filename(header)
        new_rows = modified_header.join(header.with_columns(pl.col(['KEY', 'INSTANCE_ID']).cast(pl.Utf8)),
                                        on=['ID', 'KEY', 'INSTANCE_ID'], how='anti')
        # Other keys parsed from the file name are not in the CGMES 2.4.15 header schema and are dropped at export
        new_rows = new_rows.filter(pl.col('KEY').is_in(['Model.scenarioTime', 'Model.version']))
        if not new_rows.is_empty():
            new_rows = new_rows.select(self.network.columns).cast(self.network.schema)
            # Exact duplicate triplets are dropped as well
            self.network = pl.concat([self.network, new_rows]).unique(keep='last', maintain_order=True)
            self.report['modification']['header_from_file_name'] = True

    def sanitize_file_name(self):
        self.report['modification']['sanitize_file_name'] = False
        xml_extension_typo = self.network.filter(pl.col('VALUE').str.contains('.XML', literal=True))
        if not xml_extension_typo.is_empty():
            xml_extension_typo = xml_extension_typo.with_columns(pl.col('VALUE').str.replace_all('.XML', '.xml', literal=True))
            self.network = triplets.tools.update_triplets_from_triplets(self.network, xml_extension_typo,
                                                                        update=True, add=False)
            self.report['modification']['sanitize_file_name'] = True

    def open_non_retained_switches(self):
        self.report['modification']['open_non_retained_switches'] = False
        # Open non-retained switches
        original_data, violated_switches = validator_functions.check_not_retained_switches_between_nodes(
            original_data=self.network, open_not_retained_switches=True)
        if violated_switches:
            self.network = original_data
            self.report['modification']['open_non_retained_switches'] = True

    # TODO TSO specific modifications
    def update_region_names(self):
        self.report['modification']['update_region_names'] = False
        # Update GeographicalRegion names for Denmark
        modified_data = validator_functions.modify_region_name_for_denmark(input_data=self.network)
        # Returns the input frame itself when there is nothing to fix
        if modified_data is not self.network:
            self.network = modified_data
            self.report['modification']['update_region_names'] = True

    @performance_counter(units='seconds')
    def run_pre_process_modifications(self):
        self.update_header_from_file_name()
        self.sanitize_file_name()
        if json.loads(OPEN_NON_RETAINED_SWITCHES.lower()):
            self.open_non_retained_switches()
        if json.loads(MODIFY_DK_REGIONS.lower()) and self.tso in ['DKE', 'DKW']:
            self.update_region_names()

        # Categorical KEY/INSTANCE_ID keeps the pandas copy for export small
        self.network = self.network.with_columns(pl.col(['KEY', 'INSTANCE_ID']).cast(pl.Categorical))
        return self.network


class HandlerModelsValidator:

    def __init__(self):
        self.minio_service = minio_api.ObjectStorage()
        self.elastic_service = elastic.Elastic()

    def update_opdm_metadata_object(self, id: str, body: dict):
        search_query = {"ids": {"values": [id]}}
        response = self.elastic_service.client.search(index=f"{METADATA_ELK_INDEX}*", query=search_query, size=1)
        index = response['hits']['hits'][0]['_index']
        self.elastic_service.update_document(index=index, id=id, body=body)

    def handle(self, message: bytes, properties: dict, **kwargs):

        start_time = time.time()

        # Load OPDM metadata objects from binary to json
        opdm_metadata = json.loads(message)

        # Get network models data from object storage
        opdm_objects = [models.get_content(metadata=opdm_object) for opdm_object in opdm_metadata]

        # Exclude BDS-type objects from validation
        opdm_objects = [opdm_object for opdm_object in opdm_objects if opdm_object["opde:Object-Type"] != "BDS"]
        if not opdm_objects:
            logger.warning("No OPDM objects for validations or it was type of BDS, exiting validation")
            return message, properties

        # Get the latest boundary set for validation
        latest_boundary = models.get_latest_boundary()

        # logger.info(f"Validation parameters used: {VALIDATION_LOAD_FLOW_SETTINGS}")

        # Run network model validations
        for opdm_object in opdm_objects:
            report = {}
            try:
                # Run pre-loadflow validations
                network_triplets = load_opdm_objects_to_triplets(opdm_objects=[opdm_object, latest_boundary])
                # Convert once for validator functions and pre-merge modifications
                network_triplets_pl = pl.from_pandas(network_triplets)
                pre_lf_validation = PreLFValidator(network=network_triplets_pl)
                pre_lf_validation.run_validation()

                # Run post-loadflow validations
                network = load_network_model(
                    opdm_objects=[opdm_object, latest_boundary],
                    exclude_profiles={"SV"} if json.loads(EXCLUDE_IGM_SV.lower()) else None,
                )
                post_lf_validation = PostLFValidator(network=network, network_triplets=network_triplets_pl)
                post_lf_validation.run_validation()

                # Clean DATA from OPDM object as this is already converted to other formats
                opdm_object = clean_data_from_opdm_objects(opdm_objects=[opdm_object])[0]

                # Collect both pre and post loadflow validation reports and merge
                report.update(pre_lf_validation.report)
                report.update(post_lf_validation.report)

                # Include relevant metadata fields
                report['@scenario_timestamp'] = opdm_object['pmd:scenarioDate']
                report['@time_horizon'] = opdm_object['pmd:timeHorizon']
                report['fullModel_ID'] = opdm_object['pmd:fullModel_ID']
                report['@version'] = int(opdm_object['pmd:versionNumber'])
                report['content_reference'] = opdm_object['pmd:content-reference']
                report['tso'] = opdm_object['pmd:TSO']
                report['minio_bucket'] = opdm_object['minio-bucket']

            except Exception as error:
                logger.error(f"Models validator failed with exception: {error}", exc_info=True)
                continue

            # Apply pre-processing modification to models and store modified models in Minio
            try:
                pre_merge_modification = TemporaryPreMergeModifications(network=network_triplets_pl,
                                                                        tso=opdm_object["pmd:TSO"])
                network_triplets = pre_merge_modification.run_pre_process_modifications()
                if any(pre_merge_modification.report['modification'].values()):
                    cgmes_modified_model = export_to_cgmes_zip([network_triplets.to_pandas(use_pyarrow_extension_array=True)])
                    for component in opdm_object['opde:Component']:
                        # Map exported modified file with initial inside opdm object
                        cgmes_file = [i for i in cgmes_modified_model if i.name == component['opdm:Profile']['pmd:fileName']][0]
                        cgmes_file.name = component['opdm:Profile']['pmd:content-reference'].replace('//', '/')
                        logger.info(f"Uploading modified model content to Minio: {cgmes_file.name}")
                        self.minio_service.upload_object(file_path_or_file_object=cgmes_file,
                                                         bucket_name=opdm_object['minio-bucket'],
                                                         tags={"state": "modified"})
                else:
                    logger.info(f"No pre-merge modifications applied, Minio content not updated: {opdm_object['pmd:content-reference']}")
                report.update(pre_merge_modification.report)
            except Exception as error:
                logger.error(f"Pre-merge modification of model failed: {error}", exc_info=True)

            report['duration_s'] = round(time.time() - start_time, 3)

            # Define model validity
            valid = all(report['validations'].values())

            # Update OPDM metadata object with validity status
            try:
                logger.info("Updating OPDM metadata in Elastic with model valid status")
                # self.update_opdm_metadata_object(id=opdm_object['opde:Id'], body={'valid': valid})
                opdm_object["valid"] = valid
                try:
                    opdm_object['ac_net_position'] = get_ac_net_position(models_as_triplets=network_triplets_pl)
                    opdm_object['sum_conform_load'] = get_sum_of_loads(models_as_triplets=network_triplets_pl,
                                                                       parameter_name='ConformLoad')
                except Exception as error:
                    logger.error(f"Failed to calculate AC net position / sum of loads: {error}", exc_info=True)
                self.elastic_service.send_to_elastic_bulk(
                    index=METADATA_ELK_INDEX,
                    json_message_list=[opdm_object],
                    id_from_metadata=True,
                    id_metadata_list=ELK_ID_FROM_METADATA_FIELDS.split(','),
                    hashing=json.loads(ELK_ID_HASHING.lower()),
                )
            except Exception as error:
                logger.error(f"Update OPDM metadata object failed: {error}")

            # Send validation report to Elastic
            try:
                response = self.elastic_service.send_to_elastic(index=VALIDATION_ELK_INDEX, json_message=report)
            except Exception as error:
                logger.error(f"Validation report sending to Elastic failed: {error}")

            # Send QAR lvl8 report (only models from OPDM data source)
            if report and json.loads(ENABLE_LVL8_REPORTS.lower()):
                try:
                    lvl8_report = validator_functions.get_lvl8_report_igm(report=report)
                    service_edx = edx.EDX()
                    message_id = service_edx.send_message(receiver_EIC=QAS_EIC,
                                                          business_type=QAS_MSG_TYPE,
                                                          content=lvl8_report)
                    logger.info(f"QAS-Level-8 report generated and sent with ID: {message_id}")
                except Exception as error:
                    logger.error(f"Failed to send QAS-Level-8 report with error: {error}")
            else:
                logger.warning(f"QAS-Level-8 not generated because report unavailable or disabled by configuration")

            logger.info(f"Model validation status: {valid} [duration {report['duration_s']}s]")

        return message, properties


class HandlerReleaseMemory:
    """Gives malloc caches freed after the validator handler back to the OS"""

    def handle(self, message: bytes, properties: dict, **kwargs):
        if sys.platform == 'linux':
            ctypes.CDLL('libc.so.6').malloc_trim(0)

        return message, properties


if __name__ == "__main__":
    # LOCAL TEST of the model validation handler.
    # Edit the dummy OPDM metadata below to point to a model that exists in MinIO (or OPDM, as fallback) and run:
    #   python -m emf.model_validator.model_validator
    import sys
    logging.basicConfig(
        format='%(levelname)-10s %(asctime)s.%(msecs)03d %(name)-30s %(funcName)-35s %(lineno)-5d: %(message)s',
        datefmt='%Y-%m-%dT%H:%M:%S',
        level=logging.INFO,
        handlers=[logging.StreamHandler(sys.stdout)]
    )

    # Minimum OPDM metadata object structure required by the handler.
    # Handler message is a JSON list of such objects (one object = one IGM with all its profiles).
    # Keys marked (get_content) are used for downloading data from MinIO, (handler) for the validation/report.
    dummy_opdm_metadata = [
        {
            "opde:Id": "00000000-0000-0000-0000-000000000000",           # (get_content, Elastic ID) unique object id
            "opde:Object-Type": "IGM",                                   # (handler) anything but "BDS"
            "data-source": "OPDM",                                       # (Elastic ID) OPDM / PDN etc.
            "minio-bucket": "opdm-data",                                 # (get_content, handler) bucket with files
            "pmd:TSO": "AST",                                            # (handler)
            "pmd:scenarioDate": "2025-07-06T09:30:00Z",                  # (handler)
            "pmd:timeHorizon": "1D",                                     # (handler)
            "pmd:versionNumber": "1",                                    # (handler) converted to int
            "pmd:fullModel_ID": "00000000-0000-0000-0000-000000000000",  # (handler)
            "pmd:content-reference": "CGMES/20250706T0930Z_1D_AST_001",  # (handler)
            "opde:Component": [                                          # one entry per profile file
                {
                    "opdm:Profile": {
                        "pmd:fileName": "20250706T0930Z_1D_AST_EQ_001.zip",
                        "pmd:content-reference": "CGMES/20250706T0930Z_1D_AST_EQ_001.zip",
                        "pmd:cgmesProfile": "EQ",
                    }
                },
                {
                    "opdm:Profile": {
                        "pmd:fileName": "20250706T0930Z_1D_AST_SSH_001.zip",
                        "pmd:content-reference": "CGMES/20250706T0930Z_1D_AST_SSH_001.zip",
                        "pmd:cgmesProfile": "SSH",
                    }
                },
                {
                    "opdm:Profile": {
                        "pmd:fileName": "20250706T0930Z_1D_AST_TP_001.zip",
                        "pmd:content-reference": "CGMES/20250706T0930Z_1D_AST_TP_001.zip",
                        "pmd:cgmesProfile": "TP",
                    }
                },
                {
                    "opdm:Profile": {
                        "pmd:fileName": "20250706T0930Z_1D_AST_SV_001.zip",
                        "pmd:content-reference": "CGMES/20250706T0930Z_1D_AST_SV_001.zip",
                        "pmd:cgmesProfile": "SV",
                    }
                },
            ],
        }
    ]

    # Handler expects message as bytes
    test_message = json.dumps(dummy_opdm_metadata).encode("utf-8")
    test_properties = {}

    # NB! Handler really connects to MinIO / Elastic (and EDX if ENABLE_LVL8_REPORTS is true) per app configuration
    handler = HandlerModelsValidator()
    handler.handle(message=test_message, properties=test_properties)
