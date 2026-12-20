import time
import pyodbc
from configs import getConfig

_DEADLOCK_RETRIES = 3


def _exec_write(sql, params=()):
    # SQL Server error 40001 = deadlock victim; retry with back-off.
    # Without this, a transient deadlock during save_location() silently
    # loses the result of an already-completed FTP upload: the file exists
    # on disk, but LocationInFileSystem never gets recorded, leaving the
    # row "pending" forever and the file an orphan.
    for attempt in range(_DEADLOCK_RETRIES):
        try:
            cnxn = pyodbc.connect(getConfig()['ConnectionString'])
            cursor = cnxn.cursor()
            cursor.execute(sql, params)
            cnxn.commit()
            cursor.close()
            cnxn.close()
            return
        except pyodbc.Error as e:
            if e.args[0] == '40001' and attempt < _DEADLOCK_RETRIES - 1:
                time.sleep(0.1 * (attempt + 1))
            else:
                raise


def _exec_write_many(sql, param_list):
    # One connection and one transaction for a whole batch (a per-row connection
    # costs a login + commit per URL). Same deadlock retry as _exec_write: the
    # deadlock victim's transaction is rolled back, so the retry replays the
    # whole batch from scratch rather than resuming half-way.
    for attempt in range(_DEADLOCK_RETRIES):
        cnxn = None
        try:
            cnxn = pyodbc.connect(getConfig()['ConnectionString'])
            cursor = cnxn.cursor()
            for params in param_list:
                cursor.execute(sql, params)
            cnxn.commit()
            cursor.close()
            return
        except pyodbc.Error as e:
            if e.args[0] == '40001' and attempt < _DEADLOCK_RETRIES - 1:
                time.sleep(0.1 * (attempt + 1))
            else:
                raise
        finally:
            if cnxn is not None:
                cnxn.close()


def _exec_read_one(sql, params=()):
    # Same retry semantics as _exec_write. GetPdfToDownload is itself a
    # write (it atomically claims a row), so it can deadlock too.
    for attempt in range(_DEADLOCK_RETRIES):
        try:
            cnxn = pyodbc.connect(getConfig()['ConnectionString'])
            cursor = cnxn.cursor()
            cursor.execute(sql, params)
            row = cursor.fetchone()
            cnxn.commit()
            cursor.close()
            cnxn.close()
            return row
        except pyodbc.Error as e:
            if e.args[0] == '40001' and attempt < _DEADLOCK_RETRIES - 1:
                time.sleep(0.1 * (attempt + 1))
            else:
                raise


class PdfRepository:
    @staticmethod
    def add_url(url):
        _exec_write("execute [dbo].[AddPdfUrl] @url = ?", (url,))

    @staticmethod
    def add_urls(urls: list) -> None:
        if not urls:
            return
        _exec_write_many("execute [dbo].[AddPdfUrl] @url = ?", [(url,) for url in urls])

    @staticmethod
    def get_next_to_download() -> str | None:
        row = _exec_read_one("execute [dbo].[GetPdfToDownload]")
        return row[0] if row else None

    @staticmethod
    def save_location(url, location):
        _exec_write(
            "execute [dbo].[SavePdfFileLocation] @pdfUrl = ?, @fileLocation=?",
            (url, location)
        )
