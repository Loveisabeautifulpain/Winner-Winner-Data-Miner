"""Bronze on S3, with a fake client. No network and no pyarrow."""

import io
import os
import unittest
from unittest import mock

from pipelines import storage
from pipelines.normalize import PairError, load_pair
from pipelines.normalize.bronze import list_keys

ENV = {"WWDM_STORAGE_BACKEND": "s3", "WWDM_S3_BUCKET": "bucket"}


class S3BronzeTest(unittest.TestCase):
    def setUp(self):
        patch = mock.patch.dict(os.environ, ENV)
        patch.start()
        self.addCleanup(patch.stop)

    def client(self, **behavior):
        client = mock.Mock()
        client.open_input_stream = mock.Mock(**behavior)
        return mock.patch.object(storage, "_client", return_value=client)

    def test_missing_object_is_a_bad_pair(self):
        with self.client(side_effect=FileNotFoundError), \
                self.assertRaises(PairError) as caught:
            load_pair("unused", "steam", "m1")
        self.assertEqual(caught.exception.reason, "manifest_missing")

    def test_failed_request_stops_the_run_without_names(self):
        with self.client(side_effect=OSError("bucket/secret-key")), \
                self.assertRaises(storage.StorageError) as caught:
            load_pair("unused", "steam", "m1")
        self.assertNotIn("secret", str(caught.exception))

    def test_reads_the_object_of_the_collector(self):
        with self.client(return_value=io.BytesIO(b"{}")) as client, \
                self.assertRaises(PairError) as caught:
            load_pair("unused", "steam", "m1")
        self.assertEqual(caught.exception.reason, "manifest_invalid")
        client.return_value.open_input_stream.assert_called_once_with(
            "bucket/bronze/manifests/steam/m1.json")

    def test_list_keys(self):
        with mock.patch.object(storage, "names", return_value=[
                "steam/b.json", "steam/a.json", "steam/x/y.json", "steam/n.tmp"]):
            self.assertEqual(list_keys("unused"),
                             ([("steam", "a"), ("steam", "b")], 1))

    def test_unknown_backend(self):
        with mock.patch.dict(os.environ, WWDM_STORAGE_BACKEND="S3"), \
                self.assertRaises(storage.StorageError):
            list_keys("unused")


if __name__ == "__main__":
    unittest.main()
