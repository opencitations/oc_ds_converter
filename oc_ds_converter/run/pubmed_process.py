# SPDX-FileCopyrightText: 2023-2026 Arcangelo Massari <arcangelo.massari@unibo.it>
# SPDX-FileCopyrightText: 2024 Arianna Moretti <arianna.moretti4@unibo.it>
# SPDX-FileCopyrightText: 2026 Marta Soricetti <marta.soricetti@unibo.it>
#
# SPDX-License-Identifier: ISC

import csv
import json
import os
import sys
from argparse import ArgumentParser
from collections.abc import Hashable
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime
from multiprocessing import get_context

import pandas as pd
import yaml
from filelock import FileLock

from oc_ds_converter.lib.console import advance_progress, console, create_progress
from oc_ds_converter.lib.file_manager import normalize_path
from oc_ds_converter.lib.jsonmanager import get_all_files_by_type
from oc_ds_converter.pubmed.pubmed_processing import PubmedProcessing


_CSV_FILTER = ["pmid", "doi", "title", "authors", "year", "journal", "references", "cited_by"]
_CSV_DTYPE: dict[Hashable, type[str]] = {col: str for col in _CSV_FILTER}


def find_missing_chuncks(list_of_tuples, interval) -> tuple[list, int] | None:
    all_missing_chunks: list = []
    first_row_to_be_processed = 0

    if len(list_of_tuples) < 1:
        pass
    elif len(list_of_tuples) == 1 and list_of_tuples[0] == 0:
        first_row_to_be_processed = list_of_tuples[0][1] + 1
    else:
        past_interval = list_of_tuples[0][1] - list_of_tuples[0][0] + 1
        if past_interval != interval:
            return None
        tuple_0s = [x[0] for x in list_of_tuples if x[0] != 0]
        tuple_1s = [x[1] for x in list_of_tuples]
        missing_tuple_1s = [num - 1 for num in tuple_0s if num - 1 not in tuple_1s]
        all_chunks = list_of_tuples

        if missing_tuple_1s:
            all_missing_chunks = []
            while missing_tuple_1s:
                span = interval - 1
                missing_chunks = [(x - span, x) for x in missing_tuple_1s]
                all_missing_chunks.extend(missing_chunks)

                all_missing_chunks_tuples = [tuple(chunk) for chunk in all_missing_chunks]
                list_of_tuples_tuples = [tuple(item) for item in list_of_tuples]

                all_missing_chunks_set = set(all_missing_chunks_tuples)
                list_of_tuples_set = set(list_of_tuples_tuples)

                all_chunks = all_missing_chunks_set.union(list_of_tuples_set)

                tuple_0s = [x[0] for x in all_chunks if x[0] != 0]
                tuple_1s = [x[1] for x in all_chunks]
                missing_tuple_1s = [num - 1 for num in tuple_0s if num - 1 not in tuple_1s]

        all_tuple_1s = [x[1] for x in all_chunks]
        last_row_assigned = max(all_tuple_1s)
        first_row_to_be_processed = last_row_assigned + 1

    return all_missing_chunks, first_row_to_be_processed


def new_chunks_distribution(n_spare_processes, first_row_to_be_processed, interval, n_total_rows):
    row_ranges = []
    list_of_rows_to_be_processed = list(range(first_row_to_be_processed, n_total_rows))
    spare_processes_counter = n_spare_processes
    for i in range(n_spare_processes):
        while len(list_of_rows_to_be_processed) > interval and spare_processes_counter:
            row_range_assinged = (list_of_rows_to_be_processed[0], list_of_rows_to_be_processed[interval - 1])
            row_ranges.append(row_range_assinged)
            del list_of_rows_to_be_processed[:interval]
            spare_processes_counter -= 1

    if len(list_of_rows_to_be_processed) and spare_processes_counter:
        last_chunk = (list_of_rows_to_be_processed[0], list_of_rows_to_be_processed[-1])
        row_ranges.append(last_chunk)

    return row_ranges


def assign_chunks(n_processes, interval, n_total_rows, cache, lock=None) -> tuple[list, bool] | None:
    list_of_tuples_to_process = []
    is_citing = True

    if os.path.exists(cache):
        if not lock:
            lock = FileLock(cache + ".lock")
        with lock:
            with open(cache, "r", encoding="utf-8") as c:
                try:
                    cache_dict = json.load(c)
                except json.JSONDecodeError:
                    cache_dict = dict()
    else:
        cache_dict = dict()

    if not cache_dict.get("citing") and not cache_dict.get("cited"):
        is_citing = True
        first_row_to_be_processed = 0
        list_of_tuples_to_process = new_chunks_distribution(n_processes, first_row_to_be_processed, interval, n_total_rows)
        return list_of_tuples_to_process, is_citing

    elif not cache_dict.get("citing") and cache_dict.get("cited"):
        return None

    elif cache_dict.get("cited") and cache_dict.get("citing"):
        is_citing = False
        result = find_missing_chuncks(cache_dict.get("cited"), interval)
        if result is None:
            return None
        all_missing_chunks, first_row_to_be_processed = result
        if len(all_missing_chunks) == 0:
            if first_row_to_be_processed == n_total_rows:
                return list_of_tuples_to_process, is_citing
            else:
                list_of_tuples_to_process = new_chunks_distribution(n_processes, first_row_to_be_processed, interval, n_total_rows)
                return list_of_tuples_to_process, is_citing
        else:
            list_of_tuples_to_process.extend(all_missing_chunks)
            n_processes = n_processes - len(all_missing_chunks)
            extra_list_of_tuples_to_process = new_chunks_distribution(n_processes, first_row_to_be_processed, interval, n_total_rows)
            list_of_tuples_to_process.extend(extra_list_of_tuples_to_process)
            return list_of_tuples_to_process, is_citing

    elif not cache_dict.get("cited") and cache_dict.get("citing"):
        is_citing = True
        result = find_missing_chuncks(cache_dict.get("citing"), interval)
        if result is None:
            return None
        all_missing_chunks, first_row_to_be_processed = result
        if len(all_missing_chunks) == 0:
            if first_row_to_be_processed == n_total_rows:
                return list_of_tuples_to_process, is_citing
            else:
                list_of_tuples_to_process = new_chunks_distribution(n_processes, first_row_to_be_processed, interval, n_total_rows)
                return list_of_tuples_to_process, is_citing
        else:
            list_of_tuples_to_process.extend(all_missing_chunks)
            n_processes = n_processes - len(all_missing_chunks)
            extra_list_of_tuples_to_process = new_chunks_distribution(n_processes, first_row_to_be_processed, interval, n_total_rows)
            list_of_tuples_to_process.extend(extra_list_of_tuples_to_process)
            return list_of_tuples_to_process, is_citing


def _count_rows(filepath: str) -> int:
    with open(filepath, 'r', encoding='utf-8') as f:
        return sum(1 for _ in f) - 1


def _read_row_range(filepath: str, start: int, end: int) -> list[dict]:
    """Read data rows [start, end] (0-indexed, inclusive, after header)."""
    skip = (lambda x: 0 < x <= start) if start > 0 else None
    nrows = end - start + 1
    df = pd.read_csv(filepath, usecols=_CSV_FILTER, skiprows=skip, nrows=nrows, dtype=_CSV_DTYPE)
    df.fillna("", inplace=True)
    return df.to_dict("records")


def _write_csv(rows: list[dict], filepath: str) -> None:
    if not rows:
        return
    if os.path.exists(filepath):
        dt = datetime.now().strftime("%d%m%Y_%H%M%S")
        filepath = filepath[:-4] + "_" + dt + ".csv"
    pathoo(filepath)
    with open(filepath, 'w', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, rows[0].keys(), delimiter=',', quotechar='"',
                                quoting=csv.QUOTE_ALL, escapechar='\\')
        writer.writeheader()
        writer.writerows(rows)


def _mark_chunk_done(cache: str, start: int, end: int) -> None:
    lock = FileLock(cache + ".lock")
    with lock:
        if os.path.exists(cache):
            with open(cache, 'r', encoding='utf-8') as f:
                try:
                    cache_dict = json.load(f)
                except json.JSONDecodeError:
                    cache_dict = {}
        else:
            cache_dict = {}
        chunks = cache_dict.get("citing", [])
        if [start, end] not in chunks:
            chunks.append([start, end])
        cache_dict["citing"] = chunks
        with open(cache, 'w', encoding='utf-8') as f:
            json.dump(cache_dict, f)


def process_chunk(csv_file: str, start: int, end: int, csv_dir: str,
                  publishers_filepath: str | None, orcid_doi_filepath: str | None,
                  journals_filepath: str | None, interval: int, testing: bool,
                  exclude_existing: bool, cache: str) -> None:
    rows = _read_row_range(csv_file, start, end)
    rows = [r for r in rows if r.get("references") or r.get("cited_by")]

    pubmed_csv = PubmedProcessing(
        orcid_index=orcid_doi_filepath,
        publishers_filepath_pubmed=publishers_filepath,
        journals_filepath=journals_filepath,
        testing=testing,
        exclude_existing=exclude_existing,
    )

    file_num = start // interval + 1
    base = os.path.splitext(os.path.basename(csv_file))[0]

    entities = []
    for item in rows:
        if exclude_existing:
            pmid = pubmed_csv.pmid_m.normalise(str(item['pmid']), include_prefix=True)
            if pmid and pubmed_csv.BR_redis.exists_as_set(pmid):
                continue
        tabular = pubmed_csv.csv_creator(item)
        if tabular:
            entities.append(tabular)
    if entities:
        out_path = os.path.join(csv_dir, f"{base}_{file_num}.csv")
        _write_csv(entities, out_path)
    pubmed_csv.save_updated_pref_publishers_map()

    _mark_chunk_done(cache, start, end)


def preprocess(pubmed_csv_dir: str, publishers_filepath: str | None, orcid_doi_filepath: str | None,
               csv_dir: str, journals_filepath: str | None = None, verbose: bool = False,
               interval: int = 1000, testing: bool = True, cache: str | None = None,
               exclude_existing: bool = False, max_workers: int = 1) -> None:
    if not interval:
        interval = 1000
    else:
        try:
            interval = int(interval)
        except ValueError:
            interval = 1000

    if not os.path.exists(csv_dir):
        os.makedirs(csv_dir)

    if verbose:
        if publishers_filepath or orcid_doi_filepath:
            what = []
            if publishers_filepath:
                what.append('publishers mapping')
            if orcid_doi_filepath:
                what.append('DOI-ORCID index')
            print('[INFO: pubmed_process] Processing: ' + '; '.join(what))

    if verbose:
        console.print(f'[cyan]Getting all files from {pubmed_csv_dir}[/cyan]')

    all_files, _ = get_all_files_by_type(pubmed_csv_dir, ".csv")

    for csv_file in all_files:
        assert isinstance(csv_file, str)
        base = os.path.splitext(os.path.basename(csv_file))[0]

        if cache:
            cache_abs = os.path.abspath(cache)
            cache_dir = os.path.dirname(cache_abs)
            if not os.path.exists(cache_dir):
                os.makedirs(cache_dir, exist_ok=True)
            file_cache = os.path.join(cache_dir, f"{base}_cache.json")
        else:
            file_cache = os.path.join(os.getcwd(), f"{base}_cache.json")

        n_total_rows = _count_rows(csv_file)
        if n_total_rows == 0:
            continue

        def _dispatch(chunks, csv_file: str):
            if max_workers == 1:
                for s, e in chunks:
                    process_chunk(csv_file, s, e, csv_dir,
                                  publishers_filepath, orcid_doi_filepath, journals_filepath,
                                  interval, testing, exclude_existing, file_cache)
            else:
                with ProcessPoolExecutor(max_workers=max_workers, mp_context=get_context('spawn')) as executor:
                    futures = [
                        executor.submit(
                            process_chunk, csv_file, s, e, csv_dir,
                            publishers_filepath, orcid_doi_filepath, journals_filepath,
                            interval, testing, exclude_existing, file_cache)
                        for s, e in chunks
                    ]
                    for fut in futures:
                        try:
                            fut.result()
                        except Exception as exc:
                            print(f"[CHUNK ERROR] {exc}")

        with create_progress() as progress:
            task = progress.add_task(f"[green]Processing entities ({base})", total=n_total_rows)
            while True:
                result = assign_chunks(max_workers, interval, n_total_rows, file_cache)
                if result is None:
                    break
                chunks, is_citing = result
                if not is_citing or not chunks:
                    break
                _dispatch(chunks, csv_file)
                advance_progress(progress, task, advance=sum(e - s + 1 for s, e in chunks))

        if os.path.exists(file_cache):
            os.remove(file_cache)
        lock_file = file_cache + ".lock"
        if os.path.exists(lock_file):
            os.remove(lock_file)


def pathoo(path: str) -> None:
    if not os.path.exists(os.path.dirname(path)):
        os.makedirs(os.path.dirname(path))


if __name__ == '__main__':
    arg_parser = ArgumentParser('pubmed_process.py',
                                description='This script creates meta CSV files from pubmed preprocessed dump, enriching data through of a DOI-ORCID index')
    arg_parser.add_argument('-c', '--config', dest='config', required=False,
                            help='Configuration file path')
    required = not any(arg in sys.argv for arg in {'--config', '-c'})
    arg_parser.add_argument('-pm', '--pubmed', dest='pubmed_csv_dir', required=required,
                            help='pubmed preprocessed csv files directory')
    arg_parser.add_argument('-out', '--output', dest='csv_dir', required=required,
                            help='Directory where CSV will be stored')
    arg_parser.add_argument('-p', '--publishers', dest='publishers_filepath', required=False,
                            help='CSV file path containing information about publishers (id, name, prefix, from)')
    arg_parser.add_argument('-j', '--journals', dest='journals_filepath', required=False,
                            help='JSON filepath containing information about the ISSN - journal names mapping')
    arg_parser.add_argument('-o', '--orcid', dest='orcid_doi_filepath', required=False,
                            help='DOI-ORCID index filepath, to enrich data')
    arg_parser.add_argument('-v', '--verbose', dest='verbose', action='store_true', required=False,
                            help='Show a loading bar, elapsed time and estimated time')
    arg_parser.add_argument('-int', '--interval', dest='interval', type=int, required=False, default=1000,
                            help='Number of rows per output CSV. Default is 1000')
    arg_parser.add_argument('-t', '--testing', dest='testing', action='store_true', required=False,
                            help='Run in testing mode (uses FakeRedis)')
    arg_parser.add_argument('-ca', '--cache', dest='cache', required=False,
                            help='Cache directory path for resumable processing')
    arg_parser.add_argument('--exclude-existing', dest='exclude_existing', action='store_true', required=False,
                            help='Exclude entities that already exist in Meta from the output CSV')
    arg_parser.add_argument('-m', '--max_workers', dest='max_workers', required=False, default=1, type=int,
                            help='Number of parallel worker processes. Default is 1 (single-threaded)')
    args = arg_parser.parse_args()
    config = args.config
    settings = None
    if config:
        with open(config, encoding='utf-8') as f:
            settings = yaml.full_load(f)
    pubmed_csv_dir = settings['pubmed_csv_dir'] if settings else args.pubmed_csv_dir
    interval = settings['interval'] if settings else args.interval
    pubmed_csv_dir = normalize_path(pubmed_csv_dir)
    csv_dir = settings['output'] if settings else args.csv_dir
    csv_dir = normalize_path(csv_dir)
    publishers_filepath = settings['publishers_filepath'] if settings else args.publishers_filepath
    publishers_filepath = normalize_path(publishers_filepath) if publishers_filepath else None
    journals_filepath = settings['journals_filepath'] if settings else args.journals_filepath
    journals_filepath = normalize_path(journals_filepath) if journals_filepath else None
    orcid_doi_filepath = settings['orcid_doi_filepath'] if settings else args.orcid_doi_filepath
    orcid_doi_filepath = normalize_path(orcid_doi_filepath) if orcid_doi_filepath else None
    verbose = settings['verbose'] if settings else args.verbose
    testing = settings['testing'] if settings else args.testing
    exclude_existing = settings.get('exclude_existing', False) if settings else args.exclude_existing
    max_workers = settings.get('max_workers', 1) if settings else args.max_workers
    cache = settings.get('cache_filepath') if settings else args.cache
    cache = normalize_path(cache) if cache else None
    print("Data Preprocessing Phase: started")
    preprocess(pubmed_csv_dir=pubmed_csv_dir, publishers_filepath=publishers_filepath,
               journals_filepath=journals_filepath, orcid_doi_filepath=orcid_doi_filepath, csv_dir=csv_dir,
               verbose=verbose, interval=interval, testing=testing,
               cache=cache, exclude_existing=exclude_existing, max_workers=max_workers)
