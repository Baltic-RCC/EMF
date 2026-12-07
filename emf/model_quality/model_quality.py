import logging
import config
import json
from emf.common.config_parser import parse_app_properties
from emf.common.helpers.opdm_objects import load_opdm_objects_to_triplets
from emf.common.integrations import elastic, minio_api
from emf.common.integrations.object_storage import models
from triplets.rdf_parser import load_all_to_dataframe
from emf.common.helpers.statistics import get_system_metrics, get_tieflow_data
from emf.model_quality.quality_functions import generate_quality_report, process_zipped_cgm, set_common_metadata, \
    cache_tableviews
from emf.model_quality.quality_rules import collect_model_outages

logger = logging.getLogger(__name__)

parse_app_properties(caller_globals=globals(), path=config.paths.model_quality.model_quality)


class HandlerModelQuality:

    def __init__(self):
        self.minio_service = minio_api.ObjectStorage()
        self.elastic_service = elastic.Elastic()

    def handle(self, message: bytes, properties: dict, **kwargs):

        # Load OPDM metadata objects from binary to json
        model_metadata = json.loads(message)
        object_type = properties.headers['opde:Object-Type']
        rule_sets = {'igm_rule_set': IGM_RULE_SET.split(','), 'cgm_rule_set': CGM_RULE_SET.split(',')}

        if object_type == 'CGM':
            try:
                model_data = self.minio_service.download_object(
                    model_metadata.get('minio-bucket', 'opde-confidential-models'),
                    model_metadata.get('pmd:content-reference'))
                logger.info(f"Loading merged model")
                unzipped = process_zipped_cgm(model_data)
                network = load_all_to_dataframe(unzipped)
            except Exception as error:
                logger.error(f"Failed to load CGM data: {error}", exc_info=True)
                return message, properties
            common_metadata = set_common_metadata(model_metadata, object_type)
            common_metadata.update(self._merge_report_ids(model_metadata['pmd:content-reference']))
            self._generate_and_send_report(network, object_type, model_metadata, common_metadata, rule_sets)

        elif object_type == 'IGM':
            if not model_metadata:
                logger.warning("No OPDM objects received for quality check, exiting")
                return message, properties

            latest_boundary = models.get_latest_boundary()
            for opdm_object in model_metadata:
                try:
                    model_data = models.get_content(metadata=opdm_object)
                    network = load_opdm_objects_to_triplets(opdm_objects=[model_data, latest_boundary])
                    common_metadata = set_common_metadata(opdm_object, object_type)
                except Exception as error:
                    logger.error(f"Failed to load IGM data for TSO '{opdm_object.get('pmd:TSO')}': {error}",
                                exc_info=True)
                    continue
                self._generate_and_send_report(network, object_type, opdm_object, common_metadata, rule_sets)

        else:
            logger.error("Object type metadata is incorrect")

        return message, properties

    def _merge_report_ids(self, content_reference: str) -> dict:
        """Run, task and load flow settings ids of the merged model from its merge report, for merge report dashboards"""
        keys = ('@run_id', '@task_id', 'loadflow_settings')
        try:
            reports = self.elastic_service.get_docs_by_query(index=MERGE_REPORT_ELK_INDEX, size=10,
                                                             query={"match_phrase": {"content_reference": content_reference}})
            report = reports[reports['content_reference'] == content_reference].iloc[-1]
            return {key: report.get(key) for key in keys}
        except Exception as error:
            logger.warning(f"Merge report ids not found for '{content_reference}': {error}")
            return dict.fromkeys(keys)

    def _generate_and_send_report(self, network, object_type, model_metadata, common_metadata, rule_sets):

        if network.empty:
            logger.error("Model was not loaded correctly, either missing in MinIO or incorrect data")
            return

        network = cache_tableviews(network)

        # On failure fall back to None - both consumers below recompute tieflow data inside their own error handling
        try:
            tieflow_data = get_tieflow_data(network)
        except Exception as error:
            tieflow_data = None
            logger.error(f"Failed to get tieflow data: {error}", exc_info=True)

        try:
            qa_report = generate_quality_report(self, network=network, object_type=object_type,
                                                model_metadata=model_metadata, rule_sets=rule_sets,
                                                tieflow_data=tieflow_data)
        except Exception as error:
            qa_report = {}
            logger.error(f"Failed to generate quality report: {error}", exc_info=True)

        try:
            model_statistics = get_system_metrics(network, tieflow_data=tieflow_data)
        except Exception as error:
            model_statistics = {}
            logger.error(f"Failed to get model statistics: {error}", exc_info=True)

        if model_statistics:
            model_statistics.update(common_metadata)
            try:
                self.elastic_service.send_to_elastic(index=ELK_STATISTICS_INDEX, json_message=model_statistics)
                logger.info(f"Statistics report sent to elastic index: '{ELK_STATISTICS_INDEX}'")
            except Exception as error:
                logger.error(f"Statistics report sending to Elastic failed: {error}", exc_info=True)
        else:
            logger.error("Statistics report generator failed, data not sent")

        # Send validation report to Elastic
        if qa_report:
            qa_report.update(common_metadata)
            try:
                self.elastic_service.send_to_elastic(index=ELK_QUALITY_INDEX, json_message=qa_report)
                logger.info(f"Quality report sent to elastic index: '{ELK_QUALITY_INDEX}'")
            except Exception as error:
                logger.error(f"Validation report sending to Elastic failed: {error}", exc_info=True)
        else:
            logger.error("Error, quality report generator failed, data not sent")

        # Send outages present in the model, one document per outage
        if (object_type == 'CGM' and model_metadata['pmd:Area'] in CGM_TYPE or
                object_type == 'IGM' and model_metadata['pmd:TSO'] in OUTAGE_UPDATE_TSO_LIST.split(',')):
            try:
                outages = collect_model_outages(network, self, model_metadata)
                if outages:
                    self.elastic_service.send_to_elastic_bulk(
                        index=ELK_OUTAGES_INDEX, json_message_list=[{**outage, **common_metadata} for outage in outages])
                    logger.info(f"{len(outages)} model outages sent to elastic index: '{ELK_OUTAGES_INDEX}'")
            except Exception as error:
                logger.error(f"Model outages collection or sending to Elastic failed: {error}", exc_info=True)
