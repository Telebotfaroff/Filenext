import tempfile
import unittest
from pathlib import Path

from filenext.duplicate_store import canonicalize_source_url, sha256_file


class DuplicateFingerprintTests(unittest.TestCase):
    def test_canonical_url_ignores_tracking_query_and_fragment(self):
        self.assertEqual(
            canonicalize_source_url("https://www.VePorn.com/clip-123/?utm_source=x#player"),
            "https://veporn.com/clip-123",
        )

    def test_canonical_url_preserves_non_default_port(self):
        self.assertEqual(
            canonicalize_source_url("http://example.com:8080/video?id=1"),
            "https://example.com:8080/video",
        )

    def test_sha256_is_content_based(self):
        with tempfile.TemporaryDirectory() as directory:
            first = Path(directory) / "first.mp4"
            second = Path(directory) / "renamed.mp4"
            first.write_bytes(b"same video bytes")
            second.write_bytes(b"same video bytes")
            self.assertEqual(sha256_file(first), sha256_file(second))
            second.write_bytes(b"different video bytes")
            self.assertNotEqual(sha256_file(first), sha256_file(second))


if __name__ == "__main__":
    unittest.main()
