# SPDX-FileCopyrightText: 2023 Arianna Moretti <arianna.moretti4@unibo.it>
# SPDX-FileCopyrightText: 2023-2026 Arcangelo Massari <arcangelo.massari@unibo.it>
# SPDX-FileCopyrightText: 2024 Ivan Heibi <ivan.heibi2@unibo.it>
#
# SPDX-License-Identifier: ISC


from json import loads
from re import match, sub
from time import sleep
from urllib.parse import quote, unquote

from oc_ds_converter.oc_idmanager.base import IdentifierManager
from requests import ReadTimeout, get
from requests.exceptions import ConnectionError
from oc_ds_converter.oc_idmanager.oc_data_storage.redis_manager import RedisStorageManager
from oc_ds_converter.oc_idmanager.oc_data_storage.storage_manager import StorageManager



class PMCIDManager(IdentifierManager):
    """This class implements an identifier manager for PMCID identifier"""

    def __init__(self, use_api_service: bool = True, storage_manager: StorageManager | None = None, testing: bool = True) -> None:
        """PMCID manager constructor."""
        super(PMCIDManager, self).__init__()
        self._use_api_service = use_api_service
        if storage_manager is None:
            self.storage_manager = RedisStorageManager(testing=testing)
        else:
            self.storage_manager = storage_manager
        self._api = "https://www.ncbi.nlm.nih.gov/pmc/utils/idconv/v1.0/"
        self._use_api_service = use_api_service
        self._p = "pmcid:"

        # If there's a need to obtain more metadata from a PMCID, consider using Entrez (aka E-Utilities) API (
        # https://eutils.ncbi.nlm.nih.gov/entrez/eutils/), which of course works with different parameters and
        # returns different responses.
        # The ID Converter API only provides alternative IDs (doi, pmid) for the work associated to the queried pmcid.

    def validated_as_id(self, id_string):
        arxiv_vaidation_value = self.storage_manager.get_value(id_string)
        if isinstance(arxiv_vaidation_value, bool):
            return arxiv_vaidation_value
        else:
            return None


    def is_valid(self, id_string: str, get_extra_info: bool = False) -> bool | tuple[bool, dict[str, object]]:
        pmcid = self.normalise(id_string, include_prefix=True)

        if pmcid is None:
            return False
        else:
            pmc_vaidation_value = self.storage_manager.get_value(pmcid)
            if isinstance(pmc_vaidation_value, bool):
                return pmc_vaidation_value
            else:
                if get_extra_info:
                    info = self.exists(pmcid, get_extra_info=True)
                    assert isinstance(info, tuple)
                    self.storage_manager.set_full_value(pmcid,info[1])
                    return (info[0] and self.syntax_ok(pmcid)), info[1]
                validity_check = self.syntax_ok(pmcid) and bool(self.exists(pmcid))
                self.storage_manager.set_value(pmcid, validity_check)

                return validity_check

    def normalise(self, id_string, include_prefix=False):
        try:
            if id_string.startswith(self._p):
                id_string = id_string[len(self._p):]
            else:
                id_string = id_string

            pmcid_string = sub(
                r"\0+", "", sub(r"\s+", "", unquote(id_string[id_string.index("PMC"):]))
            )
            return "%s%s" % (
                self._p if include_prefix else "",
                pmcid_string.strip(),
            )
        except (AttributeError, TypeError, ValueError):
            # Any error in processing the DOI will return None
            return None

    def syntax_ok(self, id_string):

        if not id_string.startswith("pmcid:"):
            id_string = self._p + id_string
        return True if match(r"^pmcid:PMC[1-9]\d+(\.\d{1,2})?$", id_string) else False

    def exists(self, id_string: str, get_extra_info: bool = False, allow_extra_api: str | None = None) -> bool | tuple[bool, dict[str, object]]:
        valid_bool = True
        if self._use_api_service:
            pmcid = self.normalise(id_string)
            if pmcid is not None:
                tentative = 3
                while tentative:
                    tentative -= 1
                    try:
                        parameters = {
                            'ids': quote(pmcid),
                            'format': 'json',
                            'idtype': 'pmcid'
                        }

                        r = get(self._api, params=parameters, headers=self._headers, timeout=30)
                        if r.status_code == 200:
                            r.encoding = "utf-8"
                            json_res = loads(r.text)
                            if get_extra_info:
                                extra_info_result: dict[str, object] = {}
                                try:
                                    result = True if not json_res['records'][0].get('status') =='error' else False
                                    extra_info_result['valid'] = result
                                    extra_info_result['id'] = pmcid
                                    return result, extra_info_result
                                except KeyError:
                                    extra_info_result["valid"] = False
                                    extra_info_result['id'] = pmcid
                                    return False, extra_info_result
                            try:
                                return True if not json_res['records'][0].get('status') =='error' else False

                            except KeyError:
                                return False

                        elif 400 <= r.status_code < 500:
                            if get_extra_info:
                                return False, {"id":pmcid, "valid": False}
                            return False
                    except ReadTimeout:
                        # Do nothing, just try again
                        pass
                    except ConnectionError:
                        # Sleep 5 seconds, then try again
                        sleep(5)
                valid_bool = False
            else:
                if get_extra_info:
                    return False, {"id":pmcid, "valid": False}
                return False

        if get_extra_info:
            return valid_bool, {"valid": valid_bool}
        return valid_bool

    def extra_info(self, api_response, choose_api=None, info_dict={}):
        result = {}
        result["valid"] = True
        # to be implemented
        return result
