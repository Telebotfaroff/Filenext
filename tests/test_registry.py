import unittest
from filenext.extractors import build_registry
from filenext.extractors.base import ExtractionError

class RegistryTests(unittest.TestCase):
    def test_veporn_resolves_to_site_adapter(self):
        registry = build_registry()
        self.assertEqual(type(registry.resolve("https://veporn.com/a-video")).__name__, "VePornExtractor")
    def test_direct_mp4_uses_generic_adapter(self):
        registry = build_registry()
        self.assertEqual(type(registry.resolve("https://cdn.example.org/a.mp4")).__name__, "DirectMediaExtractor")
    def test_unknown_page_is_clear_error(self):
        with self.assertRaises(ExtractionError):
            build_registry().resolve("https://example.org/watch/123")
