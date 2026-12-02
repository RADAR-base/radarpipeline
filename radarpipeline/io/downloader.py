import logging
import os
import posixpath
import re
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from stat import S_ISDIR, S_ISREG
from typing import Dict, List

from paramiko import AuthenticationException, SSHException

from radarpipeline.io.connection import CredentialException, SftpConnector

logger = logging.getLogger(__name__)

# Defaults for the optional sftp_* settings in the input config.
DEFAULT_MAX_CONNECTIONS = 4
DEFAULT_MAX_RETRIES = 3
# Seconds to wait before the first retry; doubled on every further retry.
DEFAULT_RETRY_DELAY = 5


class SftpDownloadError(Exception):
    """Raised when the data of some participants could not be downloaded."""

    def __init__(self, failures: Dict[str, BaseException]):
        self.failures = failures
        details = "; ".join(f"{uid}: {type(error).__name__}: {error}"
                            for uid, error in sorted(failures.items()))
        super().__init__(
            f"Could not download the data of {len(failures)} participant(s) "
            f"from sftp: {details}. Files that were downloaded are kept; run "
            "the pipeline again to fetch the rest.")


def is_transient_error(error: BaseException) -> bool:
    """
    Whether an error is worth retrying: a dropped or failed connection, as
    opposed to bad credentials, a missing path or a local permission problem.
    """
    if isinstance(error, (AuthenticationException, CredentialException,
                          FileNotFoundError, PermissionError)):
        return False
    return isinstance(error, (SSHException, EOFError, OSError))


class SftpDataReader():
    """
    Class for reading data from SFTP
    """
    def __init__(self, config_dict: Dict, variables: str | List[str]):
        """
        Parameters
        ----------
        config_dict : Dict
            Dictionary containing configuration for SFTP. Besides the connection
            settings it can hold:
            sftp_max_connections - how many participants to download at once,
            each over its own connection (default 4). Keep it below the server's
            limit on concurrent logins (MaxStartups is 10 in OpenSSH).
            sftp_max_retries - how many times to retry a participant after a
            connection error (default 3).
        variables : List
            List of variables to read
        """

        self.config_dict = config_dict
        self.variables = variables
        if "sftp_target_path" not in config_dict:
            now = datetime.now()
            current_time = now.strftime("%d-%m-%y::%H:%M:%S")
            self.root_dir = os.path.join("tmp", current_time)
        else:
            self.root_dir = config_dict["sftp_target_path"]
        self.max_connections = self._read_int_setting(
            "sftp_max_connections", DEFAULT_MAX_CONNECTIONS, minimum=1)
        self.max_retries = self._read_int_setting(
            "sftp_max_retries", DEFAULT_MAX_RETRIES, minimum=0)
        self.retry_delay = DEFAULT_RETRY_DELAY

    def _read_int_setting(self, key: str, default: int, minimum: int) -> int:
        value = self.config_dict.get(key, default)
        try:
            number = int(value)
        except (TypeError, ValueError):
            raise ValueError(f"{key} must be a whole number, got {value!r}")
        if number < minimum:
            raise ValueError(f"{key} must be at least {minimum}, got {number}")
        return number

    def read_sftp_data(self) -> Dict[str, int]:
        """
        Download the data of every participant into the target folder.

        Files already present locally with the same size and modification time
        as on the server are skipped, so running again resumes an interrupted
        download and only fetches new or changed files.

        Returns
        -------
        Dict[str, int]
            Number of files "downloaded" and "skipped" (already up to date)

        Raises
        ------
        SftpDownloadError
            If the data of some participants could not be downloaded, after
            the data of all the others has been.
        """
        sftp_source_path = self.config_dict.get('sftp_source_path')
        all_participants_ids = self._with_retries(
            "listing participants", self._get_all_id_sftp, sftp_source_path)
        logger.info(f"Downloading data of {len(all_participants_ids)} participants "
                    f"from sftp using up to {self.max_connections} connections")

        totals = {"downloaded": 0, "skipped": 0}
        failures = {}
        with ThreadPoolExecutor(max_workers=self.max_connections) as executor:
            futures = {
                executor.submit(self._with_retries, f"participant {uid}",
                                self._fetch_data, self.root_dir,
                                sftp_source_path, self.variables, uid): uid
                for uid in all_participants_ids
            }
            for future in as_completed(futures):
                uid = futures[future]
                try:
                    counts = future.result()
                except Exception as error:
                    logger.error(f"Failed to download data of participant {uid}: "
                                 f"{type(error).__name__}: {error}")
                    failures[uid] = error
                    continue
                for key in totals:
                    totals[key] += counts[key]

        logger.info(f"Downloaded {totals['downloaded']} files from sftp and skipped "
                    f"{totals['skipped']} already up to date, into {self.root_dir}")
        if failures:
            raise SftpDownloadError(failures)
        logger.info("To avoid redownloading, change config file to read from local")
        return totals

    def _with_retries(self, description, func, *args):
        """Call func, retrying with exponential backoff on connection errors."""
        for attempt in range(self.max_retries + 1):
            try:
                return func(*args)
            except Exception as error:
                if attempt == self.max_retries or not is_transient_error(error):
                    raise
                delay = self.retry_delay * 2 ** attempt
                logger.warning(f"sftp error while {description} "
                               f"({type(error).__name__}: {error}); retrying in "
                               f"{delay}s ({attempt + 1}/{self.max_retries})")
                time.sleep(delay)

    def get_root_dir(self) -> str:
        return self.root_dir

    def _fetch_data(self, root_path, sftp_source_path, included_var_cat,
                    uid) -> Dict[str, int]:
        """
        Download the requested variables of one participant over one connection.
        """
        counts = {"downloaded": 0, "skipped": 0}
        sftp = SftpConnector(self.config_dict, included_var_cat)
        sftp.connect()
        try:
            try:
                entries = sftp.listdir_attr(posixpath.join(sftp_source_path, uid))
            except FileNotFoundError:
                logger.warning("Folder not found: " + uid)
                return counts
            for entry in entries:
                if (S_ISDIR(entry.st_mode)
                        and self._is_src_in_category(entry.filename,
                                                     included_var_cat)):
                    self._download_tree(
                        sftp,
                        posixpath.join(sftp_source_path, uid, entry.filename),
                        os.path.join(root_path, uid, entry.filename),
                        counts)
        finally:
            sftp.close()
        return counts

    def _download_tree(self, sftp, remote_dir, local_dir, counts):
        """Recursively download remote_dir into local_dir, skipping files that
        are already up to date."""
        os.makedirs(local_dir, exist_ok=True)
        for entry in sftp.listdir_attr(remote_dir):
            remote_path = posixpath.join(remote_dir, entry.filename)
            local_path = os.path.join(local_dir, entry.filename)
            if S_ISDIR(entry.st_mode):
                self._download_tree(sftp, remote_path, local_path, counts)
            elif S_ISREG(entry.st_mode):
                if self._is_up_to_date(local_path, entry):
                    counts["skipped"] += 1
                else:
                    sftp.get(remote_path, local_path, preserve_mtime=True,
                             remote_attrs=entry)
                    counts["downloaded"] += 1

    @staticmethod
    def _is_up_to_date(local_path, remote_attrs) -> bool:
        """A local file matches the remote one if it has the same size and
        modification time (downloads preserve the remote modification time)."""
        try:
            local_stat = os.stat(local_path)
        except FileNotFoundError:
            return False
        return (remote_attrs.st_size is not None
                and remote_attrs.st_mtime is not None
                and local_stat.st_size == remote_attrs.st_size
                and int(local_stat.st_mtime) == int(remote_attrs.st_mtime))

    def _is_src_in_category(self, src, categories):
        if categories == "all":
            return True
        for category in categories:
            if "/" in category:
                category = category.split("/")[0]
            if src[:len(category)] == category:
                return True
        return False

    def _get_all_id_sftp(self, sftp_source_path):
        sftp = SftpConnector(self.config_dict, self.variables)
        uuid_pattern = re.compile(
            r'^.{8}-.{4}-.{4}-.{4}-.{12}$')
        sftp.connect()
        try:
            return [entry.filename for entry in sftp.listdir_attr(sftp_source_path)
                    if S_ISDIR(entry.st_mode) and uuid_pattern.match(entry.filename)]
        finally:
            sftp.close()
