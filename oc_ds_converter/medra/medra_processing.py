# SPDX-FileCopyrightText: 2022-2026 Arcangelo Massari <arcangelo.massari@unibo.it>
#
# SPDX-License-Identifier: ISC

from datetime import datetime
from typing import List, Tuple

from bs4 import BeautifulSoup, Tag
from oc_ds_converter.oc_idmanager import DOIManager, ORCIDManager
from oc_ds_converter.lib.csvmanager import CSVManager

from oc_ds_converter.ra_processor import RaProcessor


def _find_tag(context: Tag, name: str) -> Tag:
    tag = context.find(name)
    assert tag is not None
    return tag


class MedraProcessing(RaProcessor):
    def __init__(self, orcid_index: str | None = None):
        super().__init__(orcid_index)
        self.orcid_index = CSVManager(orcid_index)
        self._om = ORCIDManager()
    
    def csv_creator(self, xml_soup:BeautifulSoup) -> dict:
        try:
            br_type = self.get_br_type(xml_soup)
        except UnboundLocalError:
            print(xml_soup)
            raise(UnboundLocalError)
        metadata: dict = getattr(self, f"extract_from_{br_type.replace(' ', '_')}")(xml_soup)
        return self.normalise_unicode(metadata)
    
    def extract_from_book(self, xml_soup:BeautifulSoup) -> dict:
        doi = self.get_id(xml_soup)
        assert doi is not None
        ids = [doi]
        ids.extend(self.get_isbn(xml_soup))
        title = _find_tag(_find_tag(xml_soup, 'Title'), 'TitleText').get_text()
        authors, editors = self.get_contributors(xml_soup)
        return {
            'id': ' '.join(ids),
            'title': title,
            'author': '; '.join(authors),
            'issue': '',
            'volume': '',
            'venue': '',
            'pub_date': self.get_pub_date(xml_soup),
            'pages': '',
            'type': 'book',
            'publisher': self.get_publisher(xml_soup),
            'editor': '; '.join(editors)
        }

    def extract_from_book_chapter(self, xml_soup:BeautifulSoup) -> dict:
        venue_ids = self.get_isbn(xml_soup)
        monographic_work = _find_tag(xml_soup, 'MonographicWork')
        content_item = _find_tag(xml_soup, 'ContentItem')
        title_chapter = _find_tag(_find_tag(content_item, 'Title'), 'TitleText').get_text()
        title_book = _find_tag(_find_tag(monographic_work, 'Title'), 'TitleText').get_text()
        authors, editors = self.get_contributors(content_item)
        venue_name = title_book if title_book != title_chapter else ''
        return {
            'id': self.get_id(xml_soup),
            'title': title_chapter,
            'author': '; '.join(authors),
            'issue': '',
            'volume': '',
            'venue': self.build_venue_string(venue_name, venue_ids),
            'pub_date': self.get_pub_date(xml_soup),
            'pages': '',
            'type': 'book chapter',
            'publisher': self.get_publisher(xml_soup),
            'editor': '; '.join(editors)
        }

    def extract_from_journal_article(self, xml_soup:BeautifulSoup) -> dict:
        serial_publication = _find_tag(xml_soup, 'SerialPublication')
        serial_work = _find_tag(serial_publication, 'SerialWork')
        publisher_name = self.get_publisher(serial_work)
        journal_issue = _find_tag(xml_soup, 'JournalIssue')
        volume_tag = journal_issue.find('JournalVolumeNumber')
        volume = volume_tag.get_text() if volume_tag else ''
        issue_tag = journal_issue.find('JournalIssueNumber')
        issue = issue_tag.get_text() if issue_tag else ''
        content_item = _find_tag(xml_soup, 'ContentItem')
        title = _find_tag(_find_tag(content_item, 'Title'), 'TitleText').get_text()
        authors, editors = self.get_contributors(xml_soup)
        venue_name, venue_ids = self.get_venue(xml_soup)
        return {
            'id': self.get_id(xml_soup),
            'title': title,
            'author': '; '.join(authors),
            'issue': issue,
            'volume': volume,
            'venue': self.build_venue_string(venue_name, venue_ids),
            'pub_date': self.get_pub_date(content_item),
            'pages': self.get_page_range(content_item),
            'type': 'journal article',
            'publisher': publisher_name,
            'editor': '; '.join(editors)
        }
    
    def build_venue_string(self, venue_name, venue_ids):
        if venue_name and venue_ids:
            venue = f"{venue_name} [{' '.join(venue_ids)}]"
        elif venue_name and not venue_ids:
            venue = venue_name
        elif venue_ids and not venue_name:
            venue = f"[{' '.join(venue_ids)}]"
        else:
            venue = ''
        return venue

    def extract_from_series(self, xml_soup:BeautifulSoup) -> dict:
        venue_name, venue_ids = self.get_venue(xml_soup)
        doi = self.get_id(xml_soup)
        assert doi is not None
        ids = [doi]
        ids.extend(venue_ids)
        return {
            'id': ' '.join(ids),
            'title': venue_name,
            'author': '',
            'issue': '',
            'volume': '',
            'venue': '',
            'pub_date': self.get_pub_date(xml_soup),
            'pages': '',
            'type': 'series',
            'publisher': self.get_publisher(_find_tag(_find_tag(xml_soup, 'SerialPublication'), 'SerialWork')),
            'editor': ''
        }
    
    def get_id(self, context:Tag) -> str | None:
        doi_manager = DOIManager(use_api_service=False)
        return doi_manager.normalise(_find_tag(context, 'DOI').get_text(), include_prefix=True)
    
    def get_isbn(self, context:Tag) -> list:
        product_identifiers: List[Tag] = context.find_all('ProductIdentifier')
        isbn_list = list()
        if product_identifiers:
            for product_identifier in product_identifiers:
                if _find_tag(product_identifier, 'ProductIDType').get_text() in {'02', '15'}:
                    self.isbn_worker(_find_tag(product_identifier, 'IDValue').get_text(), isbn_list)
        return isbn_list
    
    def get_contributors(self, context:Tag) -> Tuple[list, list]:
        contributors: List[Tag] = context.find_all('Contributor')
        authors = list()
        editors = list()
        contributor_roles = {'A': authors, 'B': editors}
        for i, contributor in enumerate(contributors):
            contributor_role = _find_tag(contributor, 'ContributorRole').get_text()[0]
            person_name_inverted = contributor.find('PersonNameInverted')
            corporate_name = contributor.find('CorporateName')
            person_name = contributor.find('PersonName')
            names_before_key = contributor.find('NamesBeforeKey')
            key_names = contributor.find('KeyNames')
            unnamed_persons = contributor.find('UnnamedPersons')
            if person_name_inverted:
                author = person_name_inverted.get_text()
            elif names_before_key and key_names:
                author = f'{key_names.get_text()}, {names_before_key.get_text()}'
            elif key_names and not names_before_key:
                author = f'{key_names.get_text()},'
            elif corporate_name:
                author = corporate_name.get_text()
            elif person_name:
                author = person_name.get_text()
            elif unnamed_persons:
                continue
            else:
                raise(ValueError('No author name'))
            is_there_name_id = contributor.find('NameIdentifier')
            sequence_number = contributor.find('SequenceNumber')
            sequence_number = int(sequence_number.get_text()) if sequence_number else i
            if is_there_name_id:
                name_id = self._om.normalise(_find_tag(is_there_name_id, 'IDValue').get_text(), include_prefix=True)
                author += f' [{name_id}]'
            contributor_roles[contributor_role].append((sequence_number, author))
        contributor_roles = {k:[ra[1] for ra in sorted(v, key=lambda x:x[0])] for k,v in contributor_roles.items()}
        return contributor_roles['A'], contributor_roles['B']
    
    def get_pub_date(self, context:Tag) -> str:
        raw_date = context.find('PublicationDate')
        if not raw_date:
            raw_date = context.find('Date')
        if not raw_date:
            return ''
        raw_date = raw_date.get_text()
        try:
            clean_date = datetime.strptime(raw_date, '%Y%m%d').strftime('%Y-%m-%d')
        except ValueError:
            try:
                clean_date = datetime.strptime(raw_date, '%Y%m').strftime('%Y-%m')
            except ValueError:
                clean_date = datetime.strptime(raw_date, '%Y').strftime('%Y')
        return clean_date

    def get_page_range(self, context:Tag) -> str:
        page_run = context.find('PageRun')
        if page_run:
            starting_page = page_run.find('FirstPageNumber')
            ending_page = page_run.find('LastPageNumber')
            starting_page = starting_page.get_text() if starting_page else None
            ending_page = ending_page.get_text() if ending_page else None
            if starting_page and '-' in starting_page:
                starting_page = f'"{starting_page}"'
            if ending_page and '-' in ending_page:
                ending_page = f'"{ending_page}"'
            pages = f'{starting_page}-{ending_page}' if starting_page and ending_page else starting_page if starting_page else ''
        else:
            pages = ''
        return pages
    
    def get_publisher(self, context:Tag) -> str:
        publisher = context.find('Publisher')
        if publisher:
            publisher_name = publisher.find('PublisherName')
            if publisher_name:
                return publisher_name.get_text()
        return ''
    
    def get_venue(self, context:Tag) -> Tuple[str | None, list]:
        serial_publication = _find_tag(context, 'SerialPublication')
        serial_work = _find_tag(serial_publication, 'SerialWork')
        serial_work_titles: List[Tag] = serial_work.find_all('Title')
        venue_name = None
        for serial_work_title in serial_work_titles:
            if _find_tag(serial_work_title, 'TitleType').get_text() == '01':
                venue_name = _find_tag(serial_work_title, 'TitleText').get_text()
            elif _find_tag(serial_work_title, 'TitleType').get_text() == '05':
                venue_name = _find_tag(serial_work_title, 'TitleText').get_text()
        serial_versions: List[Tag] = serial_publication.find_all('SerialVersion')
        venue_ids = list()
        for serial_version in serial_versions:
            product_id_type = serial_version.find('ProductIDType')
            if _find_tag(serial_version, 'ProductForm').get_text() in {'JD', 'JB'} and product_id_type:
                if product_id_type.get_text() == '07':
                    id_value = _find_tag(serial_version, 'IDValue').get_text()
                    id_value = id_value + 'X' if len(id_value) == 7 else id_value
                    self.issn_worker(id_value, venue_ids)
        return venue_name, venue_ids
    
    @classmethod
    def get_br_type(cls, xml_soup:BeautifulSoup) -> str:
        if xml_soup.find('DOIMonographicProduct') or xml_soup.find('DOIMonographicWork'):
            br_type = 'book'
        elif xml_soup.find('DOIMonographChapterWork') or xml_soup.find('DOIMonographChapterVersion'):
            br_type = 'book chapter'
        elif xml_soup.find('DOISerialArticleWork') or xml_soup.find('DOISerialArticleVersion'):
            br_type = 'journal article'
        elif xml_soup.find('DOISerialIssueWork'):
            br_type = 'journal issue'
        elif xml_soup.find('DOISerialTitleWork'):
            br_type = 'series'
        else:
            raise UnboundLocalError("cannot access local variable 'br_type' where it is not associated with a value")
        return br_type