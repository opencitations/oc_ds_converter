# SPDX-FileCopyrightText: 2023 Arianna Moretti <arianna.moretti4@unibo.it>
# SPDX-FileCopyrightText: 2023-2026 Arcangelo Massari <arcangelo.massari@unibo.it>
# SPDX-FileCopyrightText: 2024 Ivan Heibi <ivan.heibi2@unibo.it>
#
# SPDX-License-Identifier: ISC


import re
from datetime import datetime
from re import match, sub
from time import sleep
from urllib.parse import quote

from bs4 import BeautifulSoup
from oc_ds_converter.oc_idmanager.base import IdentifierManager
from oc_ds_converter.oc_idmanager.doi import DOIManager
from oc_ds_converter.oc_idmanager.issn import ISSNManager
from requests import ReadTimeout, get
from requests.exceptions import ConnectionError

from oc_ds_converter.oc_idmanager.oc_data_storage.redis_manager import RedisStorageManager
from oc_ds_converter.oc_idmanager.oc_data_storage.storage_manager import StorageManager



class PMIDManager(IdentifierManager):
    """This class implements an identifier manager for pmid identifier"""

    def __init__(self, use_api_service: bool = True, storage_manager: StorageManager | None = None, testing: bool = True) -> None:
        """PMID manager constructor."""
        super(PMIDManager, self).__init__()
        self._api = "https://pubmed.ncbi.nlm.nih.gov/"
        self._use_api_service = use_api_service
        if storage_manager is None:
            self.storage_manager = RedisStorageManager(testing=testing)
        else:
            self.storage_manager = storage_manager

        self._p = "pmid:"
        self._im = ISSNManager()
        #regex
        self._doi_regex = r"(?<=^AID\s-\s).*\[doi\]\s*\n"
        self._pmid_regex = r"(?<=PMID-\s)[1-9]\d*"
        self._title_regex = r"(?<=^TI\s{2}-\s)(.+?)*(\n\s{6}(.+?)*)*(?=(?:\n[A-Z]{2,4}\s{,2}-\s*|$))"
        self._author_regex = r"(?<=^FAU\s-\s)(.+?)*(\n\s{6}(.+?)*)*(?=(?:\n[A-Z]{2,4}\s{,2}-\s*|$))"
        self._date_regex = r"DP\s+-\s+(\d{4}(\s?(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec))?(\s?((3[0-1])|([1-2][0-9])|([0]?[1-9])))?)"
        self._issn_regex = r"(?<=^IS\s{2}-\s)[0-9]{4}-[0-9]{3}[0-9X]"
        self._journal_regex = r"(?<=^JT\s{2}-\s)(.+?)*(\n\s{6}(.+?)*)*(?=(?:\n[A-Z]{2,4}\s{,2}-\s*|$))"
        self._volume_regex = r"(?<=^VI\s{2}-\s)(.+?)*(\n\s{6}(.+?)*)*(?=(?:\n[A-Z]{2,4}\s{,2}-\s*|$))"
        self._issue_regex = r"(?<=^IP\s{2}-\s)(.+?)*(\n\s{6}(.+?)*)*(?=(?:\n[A-Z]{2,4}\s{,2}-\s*|$))"
        self._page_regex = r"(?<=^PG\s{2}-\s)(.+?)*(\n\s{6}(.+?)*)*(?=(?:\n[A-Z]{2,4}\s{,2}-\s*|$))"
        self._type_regex = r"(?<=^PT\s{2}-\s)(.+?)*(\n\s{6}(.+?)*)*(?=(?:\n[A-Z]{2,4}\s{,2}-\s*|$))"
        self._publisher_regex = r"(?<=^PB\s{2}-\s)(.+?)*(\n\s{6}(.+?)*)*(?=(?:\n[A-Z]{2,4}\s{,2}-\s*|$))"
        self._editor_regex = r"((?<=^FED\s-\s)|(?<=^ED\s{2}-\s))(.+?)*(\n\s{6}(.+?)*)*(?=(?:\n[A-Z]{2,4}\s{,2}-\s*|$))"

    def validated_as_id(self, id_string):
        arxiv_vaidation_value = self.storage_manager.get_value(id_string)
        if isinstance(arxiv_vaidation_value, bool):
            return arxiv_vaidation_value
        else:
            return None

    def is_valid(self, id_string: str, get_extra_info: bool = False) -> bool | tuple[bool, dict[str, object]]:
        pmid = self.normalise(id_string, include_prefix=True)

        if not pmid:
            return False
        else:
            pmid_vaidation_value = self.storage_manager.get_value(pmid)
            if isinstance(pmid_vaidation_value, bool):
                return pmid_vaidation_value
            else:
                if get_extra_info:
                    info = self.exists(pmid, get_extra_info=True)
                    assert isinstance(info, tuple)
                    self.storage_manager.set_full_value(pmid,info[1])
                    return (info[0] and self.syntax_ok(pmid)), info[1]
                validity_check = self.syntax_ok(pmid) and bool(self.exists(pmid))
                self.storage_manager.set_value(pmid, validity_check)

                return validity_check



    def normalise(self, id_string, include_prefix=False):
        id_string = str(id_string)
        try:
            pmid_string = sub(r"^0+", "", sub(r"\0+", "", (sub(r"[^\d+]", "", id_string))))
            return "%s%s" % (self._p if include_prefix else "", pmid_string)
        except Exception:
            # Any error in processing the PMID will return None
            return None

    def syntax_ok(self, id_string):
        if not id_string.startswith(self._p):
            id_string = self._p + id_string
        return True if match(r"^pmid:[1-9]\d*$", id_string) else False

    def exists(self, id_string: str, get_extra_info: bool = False, allow_extra_api: str | None = None) -> bool | tuple[bool, dict[str, object]]:
        valid_bool = True
        pmid = id_string
        pmid_p = "pmid:"+pmid if not pmid.startswith("pmid:") else pmid
        if self._use_api_service:
            pmid = self.normalise(id_string)
            pmid_p = self.normalise(id_string, include_prefix=True)
            if pmid is not None:
                tentative = 3
                while tentative:
                    tentative -= 1
                    try:
                        r = get(
                            self._api + quote(pmid) + "/?format=pubmed",
                            headers=self._headers,
                            timeout=30,
                        )
                        if r.status_code == 200:
                            r.encoding = "utf-8"
                            soup = BeautifulSoup(r.text, features="lxml")
                            txt_obj = str(soup.find(id="article-details"))
                            match_pmid = re.finditer(self._pmid_regex, txt_obj, re.MULTILINE)
                            for matchNum_pmid, match_p in enumerate(match_pmid, start=1):
                                m_pmid = match_p.group()
                                if m_pmid:
                                    if get_extra_info:
                                        result = self.extra_info(txt_obj)
                                        result["id"] = pmid_p
                                        return True, result
                                    return True
                        elif r.status_code == 404:
                            if get_extra_info:
                                return False, {"id":pmid_p, "valid": False}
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
                    return False, {"id":pmid_p, "valid": False}
                return False
        if get_extra_info:
            return valid_bool, {"id":pmid_p, "valid": valid_bool}
        return valid_bool

    def extra_info(self, api_response: str, choose_api=None, info_dict={}):
        result: dict[str, object] = {}
        result["valid"] = True

        try:
            title = ""
            match_title = re.finditer(self._title_regex, api_response, re.MULTILINE)
            for matchNum_tit, match_tit in enumerate(match_title, start=1):
                m_title = match_tit.group()
                if m_title:
                    ts = re.sub(r"\s+", " ", m_title)
                    t = re.sub(r"\n", " ", ts)
                    norm_title = t.strip()
                    if norm_title is not None:
                        title = norm_title
                        break
        except TypeError:
            title = ""

        result["title"] = title

        try:
            authors = set()
            fa_aut = re.finditer(self._author_regex, api_response, re.MULTILINE)
            for matchNum_aut, match_au in enumerate(fa_aut, start=1):
                m_aut = match_au.group()
                if m_aut:
                    fau = re.sub(r"\s+", " ", m_aut)
                    nlfau = re.sub(r"\n", " ", fau)
                    norm_fau = nlfau.strip()
                    if norm_fau is not None:
                        authors.add(norm_fau)
            authorsList = list(authors)
        except TypeError:
            authorsList = []

        result["author"] = authorsList

        try:
            date_match = re.search(self._date_regex,
                api_response,
                re.IGNORECASE,
            )
            if date_match is None:
                pmid_date = ""
            else:
                date = date_match.group(1)
                re_search = re.search(
                    r"(\d{4})\s+(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)\s+((3[0-1])|([1-2][0-9])|([0]?[1-9]))",
                    date,
                    re.IGNORECASE,
                )
                if re_search is not None:
                    src = re_search.group(0)
                    datetime_object = datetime.strptime(src, "%Y %b %d")
                    pmid_date = datetime.strftime(datetime_object, "%Y-%m-%d")
                else:
                    re_search = re.search(
                        r"(\d{4})\s+(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)",
                        date,
                        re.IGNORECASE,
                    )
                    if re_search is not None:
                        src = re_search.group(0)
                        datetime_object = datetime.strptime(src, "%Y %b")
                        pmid_date = datetime.strftime(datetime_object, "%Y-%m")
                    else:
                        re_search = re.search(r"(\d{4})", date)
                        if re_search is not None:
                            src = re_search.group(0)
                            datetime_object = datetime.strptime(src, "%Y")
                            pmid_date = datetime.strftime(datetime_object, "%Y")
                        else:
                            pmid_date = ""
        except (TypeError, ValueError):
            pmid_date = ""
        result["pub_date"] = pmid_date

        try:
            issnset = set()
            fa_issn = re.finditer(self._issn_regex, api_response, re.MULTILINE)
            for matchNum_issn, match_issn in enumerate(fa_issn, start=1):
                m_issn = match_issn.group()
                if m_issn:
                    norm_issn = self._im.normalise(m_issn, include_prefix=True)
                    if norm_issn is not None:
                        issnset.add(norm_issn)
            issnlist = list(issnset)
        except TypeError:
            issnlist = []

        # CONTINUA DA QUI

        try:
            jur_title = ""
            fa_jur_title = re.finditer(self._journal_regex, api_response, re.MULTILINE)
            for matchNum_title, match_tit in enumerate(fa_jur_title, start=1):
                m_title = match_tit.group()
                if m_title:
                    s_jt = re.sub(r"\s+", " ", m_title)
                    n_jt = re.sub(r"\n", " ", s_jt)
                    norm_jour = n_jt.strip()
                    if norm_jour is not None:
                        jur_title = norm_jour
                        break
        except TypeError:
            jur_title = ""

        result["venue"] = (
            f'{jur_title} {[x for x in issnlist]}' if jur_title else str(issnlist).replace(",", "")).replace("'", "")

        try:
            volume = ""
            fa_volume = re.finditer(self._volume_regex, api_response, re.MULTILINE)
            for matchNum_volume, match_vol in enumerate(fa_volume, start=1):
                m_vol = match_vol.group()
                if m_vol:
                    vol = re.sub(r"\s+", " ", m_vol)
                    norm_volume = vol.strip()
                    if norm_volume is not None:
                        volume = norm_volume
                        break
        except TypeError:
            volume = ""

        result["volume"] = volume

        try:
            issue = ""
            fa_issue = re.finditer(self._issue_regex, api_response, re.MULTILINE)
            for matchNum_issue, match_issue in enumerate(fa_issue, start=1):
                m_issue = match_issue.group()
                if m_issue:
                    s_issue = re.sub(r"\s+", " ", m_issue)
                    n_issue = re.sub(r"\n", " ", s_issue)
                    norm_issue = n_issue.strip()
                    if norm_issue is not None:
                        issue = norm_issue
                        break
        except TypeError:
            issue = ""

        result["issue"] = issue

        try:
            pag = ""
            fa_pag = re.finditer(self._page_regex, api_response, re.MULTILINE)
            for matchNum_pag, match_pag in enumerate(fa_pag, start=1):
                m_pag = match_pag.group()
                if m_pag:
                    s_pg = re.sub(r"\s+", " ", m_pag)
                    n_pg = re.sub(r"\n", " ", s_pg)
                    norm_pag = n_pg.strip()
                    if norm_pag is not None:
                        pag = norm_pag
                        break
        except TypeError:
            pag = ""

        result["page"] = pag

        try:
            pub_types = set()
            types = re.finditer(self._type_regex, api_response, re.MULTILINE)
            for matchNum_types, match_types in enumerate(types, start=1):
                m_type = match_types.group()
                if m_type:
                    s_ty = re.sub(r"\s+", " ", m_type)
                    b_ty = re.sub(r"\n", " ", s_ty)
                    norm_type = b_ty.strip().lower()
                    if norm_type is not None:
                        pub_types.add(norm_type)
            typeslist = list(pub_types)
        except TypeError:
            typeslist = []

        result["type"] = typeslist

        try:
            publisher = set()
            publishers = re.finditer(self._publisher_regex, api_response, re.MULTILINE)
            for matchNum_publishers, match_publishers in enumerate(publishers, start=1):
                m_publishers = match_publishers.group()
                if m_publishers:
                    s_pbs = re.sub(r"\s+", " ", m_publishers)
                    n_pbs = re.sub(r"\n", " ", s_pbs)
                    norm_pbs = n_pbs.strip()
                    if norm_pbs is not None:
                        publisher.add(norm_pbs)
            publisherlist = list(publisher)
        except TypeError:
            publisherlist = []

        result["publisher"] = publisherlist

        try:
            editor = set()
            editors = re.finditer(self._editor_regex, api_response, re.MULTILINE)
            for matchNum_editors, match_editors in enumerate(editors, start=1):
                m_editors = match_editors.group()
                if m_editors:
                    s_ed = re.sub(r"\s+", " ", m_editors)
                    n_ed = re.sub(r"\n", " ", s_ed)
                    norm_ed = n_ed.strip()
                    if norm_ed is not None:
                        editor.add(norm_ed)
            editorlist = list(editor)
        except TypeError:
            editorlist = []

        result["editor"] = editorlist

        doi = ""
        try:
            map_doi = re.finditer(self._doi_regex, api_response, re.MULTILINE)
            for matchNum_doi, match_doi in enumerate(map_doi, start=1):
                m_doi = match_doi.group()
                if m_doi:
                    id = re.sub(r"\s+", " ", m_doi)
                    n_id = re.sub(r"\n", " ", id)
                    n_id_strip = n_id.strip()

                    if n_id_strip.endswith('[doi]'):
                        n_id_strip = n_id_strip[:-5]
                    dm = DOIManager()
                    norm_id = dm.normalise(n_id_strip)
                    if norm_id is not None:
                        doi = norm_id
                        break
                    else:
                        doi = ""
        except TypeError:
            doi = ""

        result["doi"] = doi

        return result
