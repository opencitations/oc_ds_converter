# SPDX-FileCopyrightText: 2023 Arianna Moretti <arianna.moretti4@unibo.it>
# SPDX-FileCopyrightText: 2023-2026 Arcangelo Massari <arcangelo.massari@unibo.it>
# SPDX-FileCopyrightText: 2024 Ivan Heibi <ivan.heibi2@unibo.it>
# SPDX-FileCopyrightText: 2026 Marta Soricetti <marta.soricetti@unibo.it>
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



class ViafManager(IdentifierManager):
    """This class implements an identifier manager for VIAF identifier"""

    def __init__(self, use_api_service: bool = True, storage_manager: StorageManager | None = None, testing: bool = True) -> None:
        """VIAF manager constructor."""
        super(ViafManager, self).__init__()
        self._use_api_service = use_api_service
        if storage_manager is None:
            self.storage_manager = RedisStorageManager(testing=testing)
        else:
            self.storage_manager = storage_manager

        self._api = "http://viaf.org/viaf/"
        self._headers = {
            "Accept": "application/json"
        }
        self._use_api_service = use_api_service
        self._p = "viaf:"


    def validated_as_id(self, id_string):
        arxiv_vaidation_value = self.storage_manager.get_value(id_string)
        if isinstance(arxiv_vaidation_value, bool):
            return arxiv_vaidation_value
        else:
            return None

    def is_valid(self, id_string: str, get_extra_info: bool = False) -> bool | tuple[bool, dict[str, object]]:
        viaf = self.normalise(id_string, include_prefix=True)
        if not viaf:
            return False
        else:
            arxiv_vaidation_value = self.storage_manager.get_value(viaf)
            if isinstance(arxiv_vaidation_value, bool):
                return arxiv_vaidation_value
            else:
                if get_extra_info:
                    info = self.exists(viaf, get_extra_info=True)
                    assert isinstance(info, tuple)
                    self.storage_manager.set_full_value(viaf, info[1])
                    return (info[0] and self.syntax_ok(viaf)), info[1]
                validity_check = self.syntax_ok(viaf) and bool(self.exists(viaf))
                self.storage_manager.set_value(viaf, validity_check)

                return validity_check

    def normalise(self, id_string, include_prefix=False):
        try:
            if id_string.startswith(self._p):
                viaf_string = id_string[len(self._p):]
            else:
                viaf_string = id_string

            viaf_string = sub("\0+", "", sub("[^0-9]", "", unquote(viaf_string)))
            return "%s%s" % (
                self._p if include_prefix else "",
                viaf_string.strip(),
            )
        except (AttributeError, TypeError):
            # Any error in processing the VIAF will return None
            return None

    def syntax_ok(self, id_string):

        if not id_string.startswith("viaf:"):
            id_string = self._p + id_string
        return True if match(r"^viaf:[1-9]\d{1,21}$", id_string) else False

    def exists(self, id_string: str, get_extra_info: bool = False, allow_extra_api: str | None = None) -> bool | tuple[bool, dict[str, object]]:
        valid_bool = True
        viaf_id = id_string
        extra_info_result: dict[str, object] = {"id": viaf_id}
        if self._use_api_service:
            viaf_id = self.normalise(id_string)
            extra_info_result = {"id": viaf_id}
            if viaf_id is not None:
                tentative = 3
                while tentative:
                    tentative -= 1
                    try:
                        r = get(self._api + quote(viaf_id), headers=self._headers, timeout=30)
                        if r.status_code == 200:
                            r.encoding = "utf-8"
                            json_res = loads(r.text)
                            if get_extra_info:
                                VIAFCluster = json_res.get('ns1:VIAFCluster')
                                if VIAFCluster:
                                    try:
                                        result = True if str(VIAFCluster['ns1:viafID']) == str(viaf_id) else False
                                        extra_info_result["valid"] = result
                                        return result, extra_info_result
                                    except KeyError:
                                        extra_info_result["valid"] = False
                                        return False, extra_info_result
                                else:
                                    extra_info_result["valid"] = False
                                    return False, extra_info_result
                            VIAFCluster = json_res.get('ns1:VIAFCluster')
                            if VIAFCluster:
                                try:
                                    result = True if str(VIAFCluster['ns1:viafID']) == str(viaf_id) else False
                                    return result
                                except KeyError:
                                    return False
                        elif 400 <= r.status_code < 500:
                            if get_extra_info:
                                extra_info_result["valid"] = False
                                return False, extra_info_result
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
                    extra_info_result["valid"] = False
                    return False, extra_info_result
                return False

        if get_extra_info:
            return valid_bool, extra_info_result
        return valid_bool

    def extra_info(self, api_response, choose_api=None, info_dict={}):
        result = {}
        result["valid"] = True
        # to be implemented
        return result
