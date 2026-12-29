import unittest

import httpx

from filenext.extractors.veporn import VePornExtractor


class VePornThumbnailFallbackTests(unittest.IsolatedAsyncioTestCase):
    async def test_uses_open_graph_image_when_video_object_has_no_thumbnail(self):
        html = """
        <html><head>
        <meta property="og:image" content="/images/social-preview.jpg">
        <meta name="twitter:image" content="/images/twitter-preview.jpg">
        <script type="application/ld+json">
        {"@type":"VideoObject","name":"Fallback video",
         "contentUrl":"https://cdn.veporn.com/video.mp4"}
        </script></head></html>
        """

        async def handler(request):
            return httpx.Response(
                200, text=html,
                headers={"content-type": "text/html; charset=utf-8"},
                request=request,
            )

        extractor = VePornExtractor(transport=httpx.MockTransport(handler))
        result = await extractor.extract(
            "https://veporn.com/fallback-video", validate_media=False
        )
        self.assertEqual(
            result.thumbnail_url,
            "https://veporn.com/images/social-preview.jpg",
        )


if __name__ == "__main__":
    unittest.main()
