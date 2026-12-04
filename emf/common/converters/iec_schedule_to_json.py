import logging
import hashlib
from lxml import etree
import aniso8601
import pytz
import json
import pandas

# Start logger
logger = logging.getLogger(__name__)


class IecSchedulesToJson:

    def __init__(self):
        pass

    def get_metadata_from_xml(self, xml: etree, include_namespace: bool = True, prefix_root: bool = False):
        """Extract all metadata present in XML root element
        Input -> xml as lxml tree
        Output -> dictionary with metadata"""

        properties_dict = {}

        # Return empty dict if input xml element is None
        if xml is None:
            return properties_dict

        # Get root element and its namespace
        root_element = xml.tag.split("}")

        # Handle XML-s without namespace
        if len(root_element) == 2:
            namespace, root = root_element
        else:
            root, = root_element
            namespace = ""

        if not prefix_root:
            properties_dict["root"] = root

        if include_namespace:
            properties_dict["namespace"] = namespace[1:]

        # Get all children of root
        for element in xml.getchildren():

            # If element has children then it is not root meta field
            if len(element.getchildren()) == 0:

                element_data = element.tag.split("}")
                if len(element_data) == 2:
                    _, element_name = element_data
                else:
                    element_name, = element_data

                # If not, then lets add its name and value to properties
                # First check text field and the v attribute (ENTSO-E legacy way to keep values in XML)
                if prefix_root:
                    element_name = f"{root}.{element_name}"

                if element.text:
                    properties_dict[element_name] = element.text
                else:
                    properties_dict[element_name] = element.get("v")

        return properties_dict

    def process_period(self, period, whole_meta):

        curve_type = whole_meta.get("TimeSeries.curveType", "A01")
        resolution = aniso8601.parse_duration(period.find('{*}resolution').text)
        start_time = aniso8601.parse_datetime(period.find('.//{*}start').text)
        end_time = aniso8601.parse_datetime(period.find('.//{*}end').text)

        points = period.findall('{*}Point')

        points_list = []

        for n, point in enumerate(points):
            position = int(eval(point.find("{*}position").text))
            value = float(eval(point.find("{*}quantity").text))
            timestamp_start = (start_time + resolution * (position - 1)).replace(tzinfo=None)

            if curve_type == "A03":
                # This curve type expects values to be valid until next change or until the end of period
                if n + 2 <= len(points):
                    next_position = int(eval(points[n + 1].find("{*}position").text))
                    timestamp_end = (start_time + resolution * (next_position - 1)).replace(tzinfo=None)
                else:
                    timestamp_end = end_time.replace(tzinfo=None)

            else:
                # Else the value is on only valid during specified resolution
                timestamp_end = timestamp_start + resolution

            points_list.append({"value": value,
                                "position": position,
                                "utc_start": timestamp_start.isoformat(),
                                "utc_end": timestamp_end.isoformat(),
                                **whole_meta})

        return points_list

    def parse_iec_xml(self, xmlstr: bytes):
        """Parses iec xml to dictionary, meta on the same row wit value and start/end time
        :param xmlstr: xml file in bytes string
        """
        # Check whether conversion triggered for specific domain, ex. STA
        domains_defined = False
        if settings.sta_in_domain or settings.sta_out_domain:
            in_domain = settings.sta_in_domain.split(',')
            out_domain = settings.sta_out_domain.split(',')
            domains_defined = True

        # To lxml etree
        xml_tree = etree.fromstring(xmlstr)

        # Get message header
        message_header = self.get_metadata_from_xml(xml_tree)

        # Get message status
        message_status = self.get_metadata_from_xml(xml_tree.find("{*}docStatus"), include_namespace=False, prefix_root=True)

        # Get all periods data
        periods = xml_tree.findall('.//{*}Period')

        data_list = []

        for period in periods:

            period_meta = self.get_metadata_from_xml(period, include_namespace=False, prefix_root=True)
            timeseries_meta = self.get_metadata_from_xml(period.getparent(), include_namespace=False, prefix_root=True)
            reason_meta = self.get_metadata_from_xml(period.find('../{*}Reason'), include_namespace=False, prefix_root=True)
            whole_meta = {**message_header, **message_status, **timeseries_meta, **period_meta, **reason_meta}

            if domains_defined:
                if timeseries_meta['TimeSeries.in_Domain.mRID'] in in_domain or timeseries_meta['TimeSeries.out_Domain.mRID'] in out_domain:
                    points_list = self.process_period(period=period, whole_meta=whole_meta)
                else:
                    continue
            else:
                points_list = self.process_period(period=period, whole_meta=whole_meta)

            data_list.extend(points_list)

        return data_list

    def convert(self, input_document: bytes, properties: object | None = None) -> tuple[bytes, str]:
        """
        Convert IEC XML schedule to ndjson
        :param input_document: The incoming iec xml
        :param properties: Pika BasicProperties object, default None
        :return: XML document and Content Type
        """
        logger.info("Converting IEC Schedule XML file to JSON")
        try:
            return json.dumps(self.parse_iec_xml(input_document), indent=4).encode(), "text/json"
        except Exception as e:
            logger.error(f"Could not parse document: {input_document[:300]}...")
            logger.error(f"Error message: {e}")


class IecSchedulesToJsonEMF(IecSchedulesToJson):

    def hash_timestamps(self, start_ts, end_ts, digest_size=4):
        # Normalize timestamps to strings
        start_ts = str(start_ts)
        end_ts = str(end_ts)

        # Combine into a single string
        combined = f"{start_ts}|{end_ts}"

        return hashlib.blake2b(combined.encode("utf-8"), digest_size=digest_size).hexdigest()

    def process_period(self, period, whole_meta, return_values_per_mtu: bool = True, mtu_resolution: str = 'PT15M'):

        curve_type = whole_meta.get("TimeSeries.curveType", "A01")
        resolution = aniso8601.parse_duration(period.find('{*}resolution').text)
        start_time = aniso8601.parse_datetime(period.find('.//{*}start').text)
        end_time = aniso8601.parse_datetime(period.find('.//{*}end').text)

        # Creating hash meta field from period start and end timestamps
        period_hash = self.hash_timestamps(start_time, end_time)

        points = period.findall('{*}Point')

        points_list = []

        covered_position_counter = 0  # used to calculate position number if per MTU approach is used
        for n, point in enumerate(points):
            position = int(eval(point.find("{*}position").text))
            value = float(eval(point.find("{*}quantity").text))
            timestamp_start = (start_time + resolution * (position - 1)).replace(tzinfo=None)

            if curve_type == "A03":
                # This curve type expects values to be valid until next change or until the end of period
                if n + 2 <= len(points):
                    next_position = int(eval(points[n + 1].find("{*}position").text))
                    timestamp_end = (start_time + resolution * (next_position - 1)).replace(tzinfo=None)
                else:
                    timestamp_end = end_time.replace(tzinfo=None)

            else:
                # Else the value is on only valid during specified resolution
                timestamp_end = timestamp_start + resolution

            if return_values_per_mtu:
                # Refactoring A03 curve type data into data per MTU
                mtu_start_range = pandas.date_range(start=timestamp_start,
                                                    end=timestamp_end,
                                                    inclusive='left',
                                                    freq=aniso8601.parse_duration(mtu_resolution),
                                                    tz=pytz.utc)
                for mtu_start in mtu_start_range:
                    covered_position_counter += 1
                    points_list.append({"value": value,
                                        "position": covered_position_counter,
                                        "utc_start": mtu_start.isoformat(),
                                        "utc_end": (mtu_start + aniso8601.parse_duration(mtu_resolution)).isoformat(),
                                        "period_hash": period_hash,
                                        **whole_meta})
            else:
                points_list.append({"value": value,
                                    "position": position,
                                    "utc_start": timestamp_start.isoformat(),
                                    "utc_end": timestamp_end.isoformat(),
                                    "period_hash": period_hash,
                                    **whole_meta})

        return points_list


if __name__ == '__main__':
    url = r"file-path.xml"
    with open(url, "rb") as f:
        xml_bytes = f.read()

    client = IecSchedulesToJsonEMF()
    body, content_type = client.convert(xml_bytes)

    from emf.common.integrations.elastic import HandlerSendToElastic
    elk_handler = HandlerSendToElastic(index=ELK_INDEX,
                                       id_from_metadata=True,
                                       id_metadata_list=ELK_ID_FROM_METADATA_FIELDS.split(','))
    elk_handler.handle(message=body)
