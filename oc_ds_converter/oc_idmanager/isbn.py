# SPDX-FileCopyrightText: 2023 Arcangelo Massari <arcangelo.massari@unibo.it>
# SPDX-FileCopyrightText: 2024 Arianna Moretti <arianna.moretti4@unibo.it>
#
# SPDX-License-Identifier: ISC


import re
from re import match, sub

from oc_ds_converter.oc_idmanager.base import IdentifierManager


class ISBNManager(IdentifierManager):
    """This class implements an identifier manager for isbn identifier"""
    def __init__(self, data={}):
        """ISBN manager constructor."""
        self._p = "isbn:"
        self._data = data
        super(ISBNManager, self).__init__()

    def is_valid(self, id_string, get_extra_info=False):
        isbn = self.normalise(id_string, include_prefix=True)
        if isbn is None:
            return False
        else:
            if isbn not in self._data or self._data[isbn] is None:
                self._data[isbn] = {"valid":self.check_digit(isbn) and self.syntax_ok(isbn)}
                return (
                    self.check_digit(isbn)
                    and self.syntax_ok(isbn)
                )
            return self._data[isbn].get("valid")

    def normalise(self, id_string, include_prefix=False):
        try:
            isbn_string = sub("[^X0-9]", "", id_string.upper())
            return "%s%s" % (self._p if include_prefix else "", isbn_string)
        except (AttributeError, TypeError):  # Any error in processing the ISBN will return None
            return None

    def check_digit(self, id_string):
        if id_string.startswith(self._p):
            spl = id_string.find(self._p) + len(self._p)
            id_string = id_string[spl:]

        id_string = id_string.replace("-", "")
        id_string = id_string.replace(" ", "")
        check_digit = False
        if len(id_string) == 13:
            total = 0
            val = 1
            for x in id_string:
                if x == "X":
                    x = 10
                total += int(x)*val
                val = 3 if val == 1 else val == 1
            if (total % 10) == 0:
                check_digit = True
        elif len(id_string) == 10:
            total = 0
            val = 10
            for x in id_string:
                if x == "X":
                    x = 10
                total += int(x)*val
                val -= 1
            if (total % 11) == 0:
                check_digit = True

        return check_digit

    def syntax_ok(self, id_string):
        id_string.replace(" ", "")
        id_string.replace("-", "")
        if not id_string.startswith(self._p):
            id_string = self._p+id_string
        if len(id_string) - len(self._p) == 13:
            return True if match("^isbn:97[89][0-9X]{10}$", id_string, re.IGNORECASE) else False
        elif len(id_string) - len(self._p) == 10:
            return True if match("^isbn:[0-9X]{10}$", id_string, re.IGNORECASE) else False
        else:
            return False

