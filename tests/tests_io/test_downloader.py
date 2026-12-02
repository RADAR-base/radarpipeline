import unittest
from pytest_sftpserver.sftp.server import SFTPServer
import pytest
from paramiko import Transport
from paramiko.channel import Channel
from paramiko.sftp_client import SFTPClient
import sys
import os

from copy import deepcopy
import threading
import time
from unittest import mock
from paramiko import AuthenticationException
from radarpipeline.io.downloader import SftpDataReader, SftpDownloadError
from dhp.test import tempfile_containing
import shutil
from tempfile import mkdtemp

STARS8192 = '*' * 8192
TEST_PATH_DIR = "tests/resources/sftp_test"

CONTENT_OBJ = {
    'mock_radar_sftp_data': {
        '5c0e2ec7-6f85-4041-9669-7145075d1754': {
            'android_phone_battery_level': {
                '20181025_1200.csv.gz': "Mock CSV",
                '20181025_1300.csv.gz': "Mock CSV",
                'schema-android_phone_battery_level.json': "Mock JSON"
            },
            'android_phone_step_count': {
                '20181025_1200.csv.gz': "Mock CSV",
                '20181025_1300.csv.gz': "Mock CSV",
                'schema-android_phone_battery_level.json': "Mock JSON"
            }
        },
        '2a02e53a-951e-4fd0-b47f-195a87096bd0': {
            'android_phone_acceleration': {
                '20181127_0900.csv.gz': "Mock CSV",
                '20181127_1000.csv.gz': "Mock CSV",
                'schema-android_phone_acceleration.json': "Mock JSON"
            },
            'android_phone_battery_level': {
                '20181123_1500.csv.gz': "Mock CSV",
                '20181123_1600.csv.gz': "Mock CSV",
                'schema-android_phone_battery_level.json': "Mock JSON"
            },
            'android_phone_step_count': {
                '20181123_1500.csv.gz': "Mock CSV",
                '20181123_1700.csv.gz': "Mock CSV",
                'schema-android_phone_step_count.json': "Mock JSON"
            }
        }
    }
}


def conn(sftpsrv):
    """return a dictionary holding argument info for the pysftp client"""
    return {'sftp_host': sftpsrv.host, 'sftp_port': sftpsrv.port,
            'sftp_username': 'user',
            'sftp_password': 'pw', 'sftp_source_path': 'mock_radar_sftp_data',
            "sftp_target_path": TEST_PATH_DIR}


@pytest.fixture(scope="session")
def sftpclient(sftpserver):
    transport = Transport((sftpserver.host, sftpserver.port))
    transport.connect(username="a", password="b")
    sftpclient = SFTPClient.from_transport(transport)
    yield sftpclient
    sftpclient.close()
    transport.close()


class TestDownloader(unittest.TestCase):

    @pytest.fixture(autouse=True)
    def prepare_fixture(self, sftpserver):
        self.sftpserver = sftpserver

    def setUp(self):
        self.variables = ['android_phone_battery_level', 'android_phone_step_count']
        self.config_dict = conn(self.sftpserver)
        self.target_path = TEST_PATH_DIR
        self.source_path = "mock_radar_sftp_data"

    def test_get_root_dir(self):
        with self.sftpserver.serve_content(CONTENT_OBJ):
            sftp_data_reader = SftpDataReader(self.config_dict, self.variables)
            root_dir = sftp_data_reader.get_root_dir()
            self.assertEqual(root_dir, self.target_path)

    def test_get_all_ids(self):
        with self.sftpserver.serve_content(CONTENT_OBJ):
            sftp_data_reader = SftpDataReader(self.config_dict, self.variables)
            ids = sftp_data_reader._get_all_id_sftp(self.source_path)
            expected_ids = ['5c0e2ec7-6f85-4041-9669-7145075d1754',
                            '2a02e53a-951e-4fd0-b47f-195a87096bd0']
            # assert list equal
            self.assertListEqual(sorted(ids), sorted(expected_ids))

    def test_read_sftp_data(self):
        with self.sftpserver.serve_content(CONTENT_OBJ):
            sftp_data_reader = SftpDataReader(self.config_dict, self.variables)
            sftp_data_reader.read_sftp_data()
        # check if the files are downloaded in the target path
        uids = ['5c0e2ec7-6f85-4041-9669-7145075d1754',
                '2a02e53a-951e-4fd0-b47f-195a87096bd0']
        for uid in uids:
            self.assertTrue(os.path.exists(os.path.join(self.target_path, uid)))
            for variable in self.variables:
                self.assertTrue(os.path.exists(os.path.join(self.target_path,
                                                            uid, variable)))

    def test_read_sftp_data_with_one_variable(self):
        with self.sftpserver.serve_content(CONTENT_OBJ):
            variables = ['android_phone_acceleration']
            sftp_data_reader = SftpDataReader(self.config_dict, variables)
            sftp_data_reader.read_sftp_data()
            uid_correct = '2a02e53a-951e-4fd0-b47f-195a87096bd0'
            self.assertTrue(os.path.exists(os.path.join(self.target_path, uid_correct)))
            for variable in variables:
                self.assertTrue(os.path.exists(os.path.join(self.target_path,
                                                            uid_correct, variable)))
            uid_incorrect = '5c0e2ec7-6f85-4041-9669-7145075d1754'
            self.assertFalse(os.path.exists(os.path.join(self.target_path,
                                                         uid_incorrect)))

    def test_read_sftp_data_with_invalid_config(self):
        with self.sftpserver.serve_content(CONTENT_OBJ):
            variables = ['invalid']
            sftp_data_reader = SftpDataReader(self.config_dict, variables)
            sftp_data_reader.read_sftp_data()
            uids = ['5c0e2ec7-6f85-4041-9669-7145075d1754',
                    '2a02e53a-951e-4fd0-b47f-195a87096bd0']
            for uid in uids:
                self.assertFalse(os.path.exists(os.path.join(self.target_path, uid)))

    def test_fetch_data(self):
        with self.sftpserver.serve_content(CONTENT_OBJ):
            sftp_data_reader = SftpDataReader(self.config_dict, self.variables)
            root_dir = sftp_data_reader.get_root_dir()
            uid = '5c0e2ec7-6f85-4041-9669-7145075d1754'
            sftp_data_reader._fetch_data(root_dir, self.source_path,
                                         self.variables, uid)
        # check if the files are downloaded in the target path
        self.assertTrue(os.path.exists(os.path.join(self.target_path, uid)))
        for variable in self.variables:
            self.assertTrue(os.path.exists(
                os.path.join(self.target_path, uid, variable)))

    def tearDown(self):
        # if self.target_path exists, remove it
        if os.path.exists(self.target_path):
            shutil.rmtree(self.target_path)


FIXED_MTIME = 1_600_000_000
UID_A = '5c0e2ec7-6f85-4041-9669-7145075d1754'
UID_B = '2a02e53a-951e-4fd0-b47f-195a87096bd0'
# battery level and step count folders of both participants, 3 files each
EXPECTED_FILE_COUNT = 12


class TestDownloaderReliability(unittest.TestCase):

    @pytest.fixture(autouse=True)
    def prepare_fixture(self, sftpserver):
        self.sftpserver = sftpserver

    def setUp(self):
        self.variables = ['android_phone_battery_level', 'android_phone_step_count']
        self.config_dict = conn(self.sftpserver)
        self.target_path = TEST_PATH_DIR
        # The test server reports the current time as every file's modification
        # time; pin it so that unchanged files look unchanged between runs.
        patcher = mock.patch("pytest_sftpserver.sftp.interface.calendar.timegm",
                             return_value=FIXED_MTIME)
        patcher.start()
        self.addCleanup(patcher.stop)

    def tearDown(self):
        if os.path.exists(self.target_path):
            shutil.rmtree(self.target_path)

    def _reader(self, **settings):
        config = dict(self.config_dict, **{key: str(value)
                                           for key, value in settings.items()})
        reader = SftpDataReader(config, self.variables)
        reader.retry_delay = 0
        return reader

    def _local_path(self, uid, variable, filename):
        return os.path.join(self.target_path, uid, variable, filename)

    def _local_files(self):
        return sorted(os.path.relpath(os.path.join(root, name), self.target_path)
                      for root, _, names in os.walk(self.target_path)
                      for name in names)

    def _fail_fetch_for(self, uid, errors):
        """Patch _fetch_data to raise the given errors, one per call, for uid."""
        original = SftpDataReader._fetch_data
        calls = []

        def fetch(reader, root_path, source_path, variables, fetch_uid):
            if fetch_uid == uid:
                calls.append(fetch_uid)
                if errors:
                    raise errors.pop(0)
            return original(reader, root_path, source_path, variables, fetch_uid)
        return mock.patch.object(SftpDataReader, "_fetch_data", fetch), calls

    def test_downloads_files_without_leftovers(self):
        with self.sftpserver.serve_content(CONTENT_OBJ):
            totals = self._reader().read_sftp_data()
        self.assertEqual(totals, {"downloaded": EXPECTED_FILE_COUNT, "skipped": 0})
        files = self._local_files()
        self.assertEqual(len(files), EXPECTED_FILE_COUNT)
        self.assertFalse([f for f in files if f.endswith(".part")])
        with open(self._local_path(UID_A, 'android_phone_step_count',
                                   '20181025_1200.csv.gz'), 'rb') as file:
            self.assertEqual(file.read(), b"Mock CSV")

    def test_second_run_skips_up_to_date_files(self):
        with self.sftpserver.serve_content(CONTENT_OBJ):
            self._reader().read_sftp_data()
            totals = self._reader().read_sftp_data()
        self.assertEqual(totals, {"downloaded": 0, "skipped": EXPECTED_FILE_COUNT})

    def test_resumes_missing_and_truncated_files(self):
        missing = self._local_path(UID_A, 'android_phone_step_count',
                                   '20181025_1200.csv.gz')
        truncated = self._local_path(UID_B, 'android_phone_battery_level',
                                     '20181123_1500.csv.gz')
        with self.sftpserver.serve_content(CONTENT_OBJ):
            self._reader().read_sftp_data()
            os.remove(missing)
            with open(truncated, 'wb') as file:
                file.write(b"Mock")
            totals = self._reader().read_sftp_data()
        self.assertEqual(totals, {"downloaded": 2,
                                  "skipped": EXPECTED_FILE_COUNT - 2})
        for path in (missing, truncated):
            with open(path, 'rb') as file:
                self.assertEqual(file.read(), b"Mock CSV")

    def test_interrupted_file_download_leaves_no_partial_file(self):
        broken_file = f"{UID_A}/android_phone_step_count/20181025_1200.csv.gz"
        real_get = SFTPClient.get

        def get(client, remotepath, localpath, *args, **kwargs):
            if remotepath.endswith(broken_file):
                with open(localpath, 'wb') as file:
                    file.write(b"Mock")
                raise EOFError("connection dropped")
            return real_get(client, remotepath, localpath, *args, **kwargs)

        with self.sftpserver.serve_content(CONTENT_OBJ), \
                mock.patch.object(SFTPClient, "get", get):
            with self.assertRaises(SftpDownloadError):
                self._reader(sftp_max_retries=0).read_sftp_data()
        self.assertFalse(os.path.exists(self._local_path(
            UID_A, 'android_phone_step_count', '20181025_1200.csv.gz')))
        self.assertFalse([f for f in self._local_files() if f.endswith(".part")])

    def test_connection_error_is_retried(self):
        patcher, calls = self._fail_fetch_for(UID_A, [EOFError("dropped")])
        with self.sftpserver.serve_content(CONTENT_OBJ), patcher:
            totals = self._reader(sftp_max_retries=2).read_sftp_data()
        self.assertEqual(len(calls), 2)
        self.assertEqual(totals["downloaded"], EXPECTED_FILE_COUNT)

    def test_failed_participant_is_reported_and_others_downloaded(self):
        patcher, calls = self._fail_fetch_for(
            UID_A, [EOFError("dropped") for _ in range(3)])
        with self.sftpserver.serve_content(CONTENT_OBJ), patcher:
            with self.assertRaises(SftpDownloadError) as context:
                self._reader(sftp_max_retries=2).read_sftp_data()
        self.assertEqual(list(context.exception.failures), [UID_A])
        self.assertIn(UID_A, str(context.exception))
        self.assertEqual(len(calls), 3)
        for variable in self.variables:
            self.assertTrue(os.path.isdir(
                os.path.join(self.target_path, UID_B, variable)))

    def test_authentication_error_is_not_retried(self):
        patcher, calls = self._fail_fetch_for(
            UID_A, [AuthenticationException("bad key")])
        with self.sftpserver.serve_content(CONTENT_OBJ), patcher:
            with self.assertRaises(SftpDownloadError):
                self._reader(sftp_max_retries=3).read_sftp_data()
        self.assertEqual(len(calls), 1)

    def test_connections_are_capped(self):
        original = SftpDataReader._fetch_data
        lock = threading.Lock()
        active = [0]
        peak = [0]

        def fetch(*args):
            with lock:
                active[0] += 1
                peak[0] = max(peak[0], active[0])
            try:
                time.sleep(0.2)
                return original(*args)
            finally:
                with lock:
                    active[0] -= 1

        with self.sftpserver.serve_content(CONTENT_OBJ), \
                mock.patch.object(SftpDataReader, "_fetch_data", fetch):
            reader = self._reader(sftp_max_connections=1)
            reader.read_sftp_data()
        self.assertEqual(reader.max_connections, 1)
        self.assertEqual(peak[0], 1)

    def test_invalid_settings_are_rejected(self):
        for settings in ({"sftp_max_connections": "many"},
                         {"sftp_max_connections": 0},
                         {"sftp_max_retries": -1}):
            with self.subTest(settings=settings):
                with self.assertRaises(ValueError):
                    self._reader(**settings)
