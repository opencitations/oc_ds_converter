# SPDX-FileCopyrightText: 2023 Arianna Moretti <arianna.moretti4@unibo.it>
# SPDX-FileCopyrightText: 2023 Marta Soricetti <marta.soricetti@unibo.it>
# SPDX-FileCopyrightText: 2023-2026 Arcangelo Massari <arcangelo.massari@unibo.it>
# SPDX-FileCopyrightText: 2024 Ivan Heibi <ivan.heibi2@unibo.it>
#
# SPDX-License-Identifier: ISC

import xml.etree.ElementTree as ET
from re import match, sub
from time import sleep
from urllib.parse import quote

from bs4 import BeautifulSoup
from oc_ds_converter.oc_idmanager.base import IdentifierManager
from requests import ReadTimeout, get
from oc_ds_converter.oc_idmanager.oc_data_storage.redis_manager import RedisStorageManager
from oc_ds_converter.oc_idmanager.oc_data_storage.storage_manager import StorageManager


class JIDManager(IdentifierManager):
    """This class implements an identifier manager for jid identifier"""
    def __init__(self, use_api_service: bool = True, storage_manager: StorageManager | None = None, testing: bool = True) -> None:
        """JID manager constructor"""
        super(JIDManager, self).__init__()
        self.use_api_service = use_api_service
        if storage_manager is None:
            self.storage_manager = RedisStorageManager(testing=testing)
        else:
            self.storage_manager = storage_manager

        self._p = "jid:"
        self._api = "https://api.jstage.jst.go.jp/searchapi/"
        self._api2 = "https://www.jstage.jst.go.jp/browse/"
        self._headers = {
            "User-Agent": "Identifier Manager / OpenCitations Indexes "
                          "(http://opencitations.net; mailto:contact@opencitations.net)"
        }

    def validated_as_id(self, id_string):
        jid_validation_value = self.storage_manager.get_value(id_string)
        if isinstance(jid_validation_value, bool):
            return jid_validation_value
        else:
            return None

    def is_valid(self, id_string: str, get_extra_info: bool = False) -> bool | tuple[bool, dict[str, object]]:
        """Check if a jid is valid.

            Args:
                id_string (str): the jid to check

            Returns:
                bool: true if the jid is valid, false otherwise.
        """
        jid = self.normalise(id_string, include_prefix=True)

        if jid is None:
            return False
        else:
            jid_validation_value = self.storage_manager.get_value(jid)
            if isinstance(jid_validation_value, bool):
                if get_extra_info:
                        return jid_validation_value, {"id":jid, "valid": jid_validation_value}
                return jid_validation_value
            else:
                if get_extra_info:
                    info = self.exists(jid, get_extra_info=True)
                    assert isinstance(info, tuple)
                    self.storage_manager.set_full_value(jid, info[1])
                    return (info[0] and self.syntax_ok(jid)), info[1]
                validity_check = self.syntax_ok(jid) and bool(self.exists(jid))
                self.storage_manager.set_value(jid, validity_check)

                return validity_check



    def normalise(self, id_string, include_prefix=False):
        """It returns the jid normalized.

        Args:
            id_string (str): the jid to normalize.
            include_prefix (bool, optional): indicates if include the prefix. Defaults to False.

        Returns:
            str: the normalized jid
        """
        try:
            if id_string.startswith(self._p):
                jid_string = id_string[len(self._p):]
            else:
                jid_string = id_string
            jid_string = sub("[^/a-z0-9]", "", jid_string.lower())
            return "%s%s" % (self._p if include_prefix else "", jid_string)
        except (AttributeError, TypeError):
            # Any error in processing the JID will return None
            return None

    def syntax_ok(self, id_string):
        if not id_string.startswith(self._p):
            id_string = self._p+id_string
        return True if match("^jid:[a-z]+([12][0-9]{3}){0,1}[a-z]*$", id_string) else False



    def exists(self, id_string: str, get_extra_info: bool = False, allow_extra_api: str | None = None) -> bool | tuple[bool, dict[str, object]]:
        valid_bool = True
        if self.use_api_service:
            jid = self.normalise(id_string)
            if jid is not None:
                tentative = 3
                while tentative:
                    tentative -= 1
                    try:
                        r = get(self._api+ "/do?service=2&cdjournal=" + quote(jid), headers=self._headers, timeout=30)
                        #fromstring() parses XML from a string directly into an Element, which is the root element of the parsed tree
                        root = ET.fromstring(r.content)
                        status_element = root.find(".//{http://www.w3.org/2005/Atom}status")
                        assert status_element is not None
                        status = status_element.text
                        if status =="0":
                            if get_extra_info:
                                return True, self.extra_info(r.content)
                            return True
                        elif status == "ERR_001":
                            if get_extra_info:
                                return False, {"valid": False}
                            return False
                        else:
                            tentative=3
                            while tentative:
                                tentative -=1
                                try:
                                    r = get(self._api+ "/do?service=2&cdjournal=" + quote(jid), headers=self._headers, timeout=30)
                                    # fromstring() parses XML from a string directly into an Element, which is the root element of the parsed tree
                                    root = ET.fromstring(r.content)
                                    status_element = root.find(".//{http://www.w3.org/2005/Atom}status")
                                    assert status_element is not None
                                    status = status_element.text
                                    if status == "0":
                                        if get_extra_info:
                                            return True, self.extra_info(r.content)
                                        return True
                                    elif status == "ERR_001":
                                        if get_extra_info:
                                            return False, {"valid": False}
                                        return False
                                except ReadTimeout:
                                # Do nothing, just try again
                                    pass
                                except ConnectionError:
                                # Sleep 5 seconds, then try again
                                    sleep(5)

                            # call to the other API
                            try:
                                r = get(self._api2 + quote(jid), headers=self._headers, timeout=30)
                                if r.status_code == 404:
                                    if get_extra_info:
                                        return False, {"valid": False}
                                    return False
                                elif r.status_code == 200:
                                    r.encoding = "utf-8"
                                    soup = BeautifulSoup(r.text, features="lxml")
                                    txt_obj = str(soup.find(id="page-content"))
                                    if get_extra_info:
                                        return True, self.extra_info(txt_obj)
                                    return True
                            except ReadTimeout:
                                # Do nothing, just try again
                                    pass
                            except ConnectionError:
                            # Sleep 5 seconds, then try again
                                sleep(5)

                            if get_extra_info:
                                return False, {"valid": False}
                            return False
                    except ReadTimeout:
                        # Do nothing, just try again
                        pass
                    except ConnectionError:
                        # Sleep 5 seconds, then try again
                        sleep(5)

                valid_bool=False

            else:
                if get_extra_info:
                    return False, {"valid": False}
                return False
        if get_extra_info:
            return valid_bool, {"valid": valid_bool}
        return valid_bool


    def extra_info(self, api_response: bytes | str, choose_api=None, info_dict={}):
        result = {}
        result["valid"] = True
        return result
