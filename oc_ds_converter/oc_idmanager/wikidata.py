# SPDX-FileCopyrightText: 2023-2024 Arcangelo Massari <arcangelo.massari@unibo.it>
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
from typing import Optional
from oc_ds_converter.oc_idmanager.oc_data_storage.storage_manager import StorageManager
from oc_ds_converter.oc_idmanager.oc_data_storage.in_memory_manager import InMemoryStorageManager


class WikidataManager(IdentifierManager):
    """This class implements an identifier manager for wikidata identifier"""

    def __init__(self, use_api_service = True, storage_manager:Optional[StorageManager] = None):
        """Wikidata manager constructor."""
        super(WikidataManager, self).__init__()
        self._api = "https://www.wikidata.org/wiki/Special:EntityData/"
        self._use_api_service = use_api_service
        if storage_manager is None:
            self.storage_manager = InMemoryStorageManager()
        else:
            self.storage_manager = storage_manager
        self._p = "wikidata:"

    def validated_as_id(self, id_string):
        wikidata_validation_value = self.storage_manager.get_value(id_string)
        if isinstance(wikidata_validation_value, bool):
            return wikidata_validation_value
        else:
            return None

    def is_valid(self, id_string: str, get_extra_info: bool = False) -> bool | tuple[bool, dict[str, object]]:
        wikidata_id = self.normalise(id_string, include_prefix=True)

        if wikidata_id is None:
            if get_extra_info:
                return False, {"id":wikidata_id, "valid": False}
            return False
        else:
            wikidata_validation_value = self.storage_manager.get_value(wikidata_id)
            if isinstance(wikidata_validation_value, bool):
                if get_extra_info:
                    return wikidata_validation_value, {"id": wikidata_id, "valid": wikidata_validation_value}
                return wikidata_validation_value

            else:
                if get_extra_info:
                    info = self.exists(wikidata_id, get_extra_info=True)
                    assert isinstance(info, tuple)
                    self.storage_manager.set_full_value(wikidata_id, info[1])
                    return (info[0] and self.syntax_ok(wikidata_id)), info[1]
                validity_check = self.syntax_ok(wikidata_id) and bool(self.exists(wikidata_id))
                self.storage_manager.set_value(wikidata_id, validity_check)
                return validity_check

    def normalise(self, id_string, include_prefix=False):
        try:
            if id_string.startswith(self._p):
                wikidata_string = id_string[len(self._p):]
            else:
                wikidata_string = id_string

            wikidata_string = sub("\0+", "", sub("[^Q0-9]", "", unquote(wikidata_string).upper()))
            return "%s%s" % (
                self._p if include_prefix else "",
                wikidata_string.strip(),
            )
        except (AttributeError, TypeError):
            # Any error in processing the Q-ID will return None
            return None

    def syntax_ok(self, id_string):

        if not id_string.startswith("wikidata:"):
            id_string = self._p + id_string
        return True if match("^wikidata:Q[1-9]\\d*$", id_string) else False

    def exists(self, id_string: str, get_extra_info: bool = False, allow_extra_api: str | None = None) -> bool | tuple[bool, dict[str, object]]:
        valid_bool = True
        if self._use_api_service:
            wikidata_id = self.normalise(id_string)
            if wikidata_id is not None:
                tentative = 3
                while tentative:
                    tentative -= 1
                    try:
                        r = get(self._api + quote(wikidata_id), headers=self._headers, timeout=30)
                        if r.status_code == 200:
                            r.encoding = "utf-8"
                            json_res = loads(r.text)
                            if get_extra_info:
                                extra_info_result: dict[str, object] = {}
                                try:
                                    result = True if json_res['entities'][f"{wikidata_id}"]['id'] == str(wikidata_id) else False
                                    extra_info_result['valid'] = result
                                    return result, extra_info_result
                                except KeyError:
                                    extra_info_result["valid"] = False
                                    return False, extra_info_result
                                # return True if json_res['entities'][f"{wikidata_id}"]['id'] == str(
                                #     wikidata_id) else False, self.extra_info(json_res)
                            try:
                                return True if json_res['entities'][f"{wikidata_id}"]['id'] == str(wikidata_id) else False
                            except KeyError:
                                return False

                        elif 400 <= r.status_code < 500:
                            if get_extra_info:
                                return False, {"valid": False}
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
                    return False, {"valid": False}
                return False

        if get_extra_info:
            return valid_bool, {"valid": valid_bool}
        return valid_bool

    def extra_info(self, api_response, choose_api=None, info_dict={}):
        result = {}
        result["valid"] = True
        # to be implemented
        return result
