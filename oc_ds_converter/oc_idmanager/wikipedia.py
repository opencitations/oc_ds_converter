# SPDX-FileCopyrightText: 2023-2024 Arcangelo Massari <arcangelo.massari@unibo.it>
#
# SPDX-License-Identifier: ISC


from json import loads
from re import match, sub
from time import sleep
from urllib.parse import unquote

from oc_ds_converter.oc_idmanager.base import IdentifierManager
from requests import ReadTimeout, get
from requests.exceptions import ConnectionError


class WikipediaManager(IdentifierManager):
    """This class implements an identifier manager for wikidata identifier"""

    def __init__(self, data={}, use_api_service=True):
        """Wikipedia manager constructor."""
        super(WikipediaManager, self).__init__()
        self._api = "https://en.wikipedia.org/w/api.php/"
        self._use_api_service = use_api_service
        self._p = "wikipedia:"
        self._data = data

    def is_valid(self, id_string: str, get_extra_info: bool = False) -> bool | tuple[bool, dict[str, object]]:

        wikipedia_id = self.normalise(id_string, include_prefix=True)

        if wikipedia_id is None:
            return False
        else:
            if wikipedia_id not in self._data or self._data[wikipedia_id] is None:
                if get_extra_info:
                    info = self.exists(wikipedia_id, get_extra_info=True)
                    assert isinstance(info, tuple)
                    self._data[wikipedia_id] = info[1]
                    return (info[0] and self.syntax_ok(wikipedia_id)), info[1]
                self._data[wikipedia_id] = dict()
                self._data[wikipedia_id]["valid"] = True if (self.syntax_ok(wikipedia_id) and self.exists(wikipedia_id)) else False
                return self._data[wikipedia_id].get("valid")
            if get_extra_info:
                return self._data[wikipedia_id].get("valid"), self._data[wikipedia_id]
            return self._data[wikipedia_id].get("valid")

    def normalise(self, id_string, include_prefix=False):
        try:
            if id_string.startswith(self._p):
                wikipedia_string = id_string[len(self._p):]
            else:
                wikipedia_string = id_string

            wikipedia_string = sub("\0+", "", sub("[^0-9]", "", unquote(wikipedia_string)))
            return "%s%s" % (
                self._p if include_prefix else "",
                wikipedia_string.strip(),
            )
        except (AttributeError, TypeError):
            # Any error in processing the MediaWiki pageID will return None
            return None

    def syntax_ok(self, id_string):

        if not id_string.startswith("wikipedia:"):
            id_string = self._p + id_string
        return True if match("^wikipedia:[1-9][0-9]*$", id_string) else False

    def exists(self, id_string: str, get_extra_info: bool = False, allow_extra_api: str | None = None) -> bool | tuple[bool, dict[str, object]]:
        valid_bool = True
        if self._use_api_service:
            wikipedia_id = self.normalise(id_string)
            if wikipedia_id is not None:
                tentative = 3
                while tentative:
                    tentative -= 1
                    try:
                        query_params = {
                            "action": "query",
                            "pageids" : wikipedia_id,
                            "format": "json",
                            "formatversion": "1",  # format of json output (current version 1; might be replaced w/ v.2)
                        }

                        r = get(self._api, params=query_params, headers=self._headers, timeout=30)  # controlla
                        if r.status_code == 200:
                            r.encoding = "utf-8"
                            json_res = loads(r.text)
                            if get_extra_info:
                                extra_info_result: dict[str, object] = {}
                                try:
                                    result = True if 'title' in json_res['query']['pages'][wikipedia_id].keys() else False
                                    extra_info_result["valid"] = result
                                    return result, extra_info_result
                                except KeyError:
                                    extra_info_result["valid"] = False
                                    return False, extra_info_result
                            try:
                                return True if 'title' in json_res['query']['pages'][wikipedia_id].keys() else False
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
                valid_bool=False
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
