"""FileNext chunked uploader: four parallel 10 MiB parts by default."""
from __future__ import annotations
import asyncio
import mimetypes
from dataclasses import dataclass
from pathlib import Path
import httpx

@dataclass(frozen=True, slots=True)
class UploadResult:
    file_id: str
    share_url: str
    name: str
    size: int

class FileNextUploadError(Exception): pass

class FileNextUploader:
    def __init__(self, api_key: str, *, workers: int = 4, timeout: float = 600):
        if not api_key: raise ValueError("FILENEXT_API_KEY is required.")
        if workers < 1 or workers > 4: raise ValueError("workers must be between 1 and 4.")
        self.api_key, self.workers, self.timeout = api_key, workers, timeout
        self.api = "https://videonext.in/api/v1"

    async def upload(self, path: Path, *, name: str | None = None) -> UploadResult:
        path = Path(path)
        size = path.stat().st_size
        if not size: raise FileNextUploadError("Cannot upload an empty file.")
        filename = name or path.name
        mime = mimetypes.guess_type(filename)[0] or "application/octet-stream"
        headers = {"Authorization": f"Bearer {self.api_key}", "Accept": "application/json"}
        limits = httpx.Limits(max_connections=self.workers + 4, max_keepalive_connections=self.workers + 2)
        async with httpx.AsyncClient(timeout=httpx.Timeout(self.timeout, connect=20), limits=limits) as client:
            start = await client.post(f"{self.api}/uploads", headers=headers,
                json={"name": filename, "size": size, "mime": mime})
            if not start.is_success: raise FileNextUploadError(f"FileNext start failed: HTTP {start.status_code} {start.text[:500]}")
            data = start.json()
            upload_id, part_size, part_count = data["upload_id"], int(data["part_size"]), int(data["part_count"])
            urls = {int(p["part_number"]): p["url"] for p in data.get("parts", [])}
            done = {int(p["part_number"]) for p in data.get("uploaded_parts", [])}
            pending = [n for n in range(1, part_count + 1) if n not in done]
            missing = [n for n in pending if n not in urls]
            for offset in range(0, len(missing), 100):
                resp = await client.post(f"{self.api}/uploads/{upload_id}/parts", headers=headers,
                                         json={"part_numbers": missing[offset:offset+100]})
                if not resp.is_success: raise FileNextUploadError(f"Could not get signed part URLs: HTTP {resp.status_code}")
                urls.update({int(p["part_number"]): p["url"] for p in resp.json().get("parts", [])})
            semaphore = asyncio.Semaphore(self.workers)
            async def put_part(number: int):
                start_at = (number - 1) * part_size
                length = min(part_size, size - start_at)
                with path.open("rb") as handle:
                    handle.seek(start_at); chunk = await asyncio.to_thread(handle.read, length)
                if len(chunk) != length: raise FileNextUploadError(f"Could not read complete part {number}.")
                async with semaphore:
                    for attempt in range(5):
                        signed = urls.get(number)
                        if not signed: raise FileNextUploadError(f"No signed URL for part {number}.")
                        try:
                            response = await client.put(signed, content=chunk, timeout=self.timeout)
                            response.raise_for_status()
                            return
                        except httpx.HTTPError:
                            if attempt == 4: raise
                            await asyncio.sleep(attempt + 1)
                            refresh = await client.post(f"{self.api}/uploads/{upload_id}/parts",
                                headers=headers, json={"part_numbers": [number]})
                            if not refresh.is_success: raise FileNextUploadError(f"Could not refresh URL for part {number}.")
                            parts = refresh.json().get("parts", [])
                            if not parts: raise FileNextUploadError(f"No refreshed URL for part {number}.")
                            urls[number] = parts[0]["url"]
            try:
                await asyncio.gather(*(put_part(n) for n in pending))
                complete = await client.post(f"{self.api}/uploads/{upload_id}/complete", headers=headers)
                if not complete.is_success:
                    raise FileNextUploadError(f"FileNext completion failed: HTTP {complete.status_code} {complete.text[:500]}")
                result = complete.json()
                share = result.get("share_url")
                file_id = result.get("file_id")
                if not share or not file_id: raise FileNextUploadError("FileNext completed but did not return file_id/share_url.")
                return UploadResult(str(file_id), str(share), str(result.get("name", filename)), int(result.get("size", size)))
            except Exception:
                # Keep the remote upload session resumable; caller logs this error without secrets.
                raise
