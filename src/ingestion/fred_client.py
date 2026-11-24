
import json
import time

import requests

FRED_EARLIEST = "1776-07-04"   # FRED's "beginning of time" for data 
FRED_LATEST = "9999-12-31"     # FRED's "still valid" date
RETRYABLE_STATUS = {429, 500, 502, 503, 504} #error codes that are worth retrying


class FredAPIError(Exception):
    """Raised when FRED can't give us a usable response."""


class FredClient:
    def __init__(
        self,
        api_key,
        base_url="https://api.stlouisfed.org/fred",
        timeout_seconds=20,
        max_retries=3,
        retry_backoff_seconds=2,
        request_delay_seconds=0.6,
    ):
        if not api_key:
            raise ValueError("api_key is required")
        self._api_key = api_key
        self.base_url = base_url.rstrip("/")
        self.timeout_seconds = timeout_seconds
        self.max_retries = max_retries
        self.retry_backoff_seconds = retry_backoff_seconds
        self.request_delay_seconds = request_delay_seconds
        self._last_request_at = 0.0
        self._session = requests.Session()

    @classmethod
    def from_settings(cls, api_key, settings):
        """Build a client from the 'fred_api' section of settings.yml."""
        api = settings["fred_api"]
        return cls(
            api_key=api_key,
            base_url=api["base_url"],
            timeout_seconds=api["timeout_seconds"],
            max_retries=api["max_retries"],
            retry_backoff_seconds=api["retry_backoff_seconds"],
            request_delay_seconds=api["request_delay_seconds"],
        )

    def get_series_metadata(self, series_id):
        """Returns series metadata from the client"""
        params = {"series_id": series_id}
        return self._get("series", params), params

    def get_observations(
        self,
        series_id,
        realtime_start=FRED_EARLIEST,
        realtime_end=FRED_LATEST,
        page_size=100000,
    ):
        """ returns a list of the raw parameters, with one per page.
        The default realtime range asks for every entry from starr of time """
        pages = []
        offset = 0
        while True:
            params = {
                "series_id": series_id,
                "output_type": 1,
                "sort_order": "asc",
                "limit": page_size,
                "offset": offset,
            }
            if realtime_start is not None:
                params["realtime_start"] = realtime_start
            if realtime_end is not None:
                params["realtime_end"] = realtime_end
            raw_text = self._get("series/observations", params)
            pages.append((raw_text, params))

            body = json.loads(raw_text)
            received = len(body.get("observations", []))
            offset += received
            if received == 0 or offset >= body.get("count", 0):
                break
        return pages

   #client code 
    #call the api 
    def _get(self, endpoint, params):
        url = f"{self.base_url}/{endpoint}"
        full_params = {**params, "api_key": self._api_key, "file_type": "json"}
        last_error = None

        for attempt in range(self.max_retries + 1):
            self._wait_for_rate_limit()
            try:
                response = self._session.get(url, params=full_params, timeout=self.timeout_seconds)
            except (requests.exceptions.Timeout, requests.exceptions.ConnectionError):
                last_error = "timeout or connection error"
            else:
                if response.ok:
                    return response.text
                if response.status_code not in RETRYABLE_STATUS:
                    raise FredAPIError(
                        f"{endpoint} for {params.get('series_id')} failed with "
                        f"HTTP {response.status_code}: {response.text[:200]}"
                    )
                last_error = f"HTTP {response.status_code}"

            if attempt < self.max_retries:
                time.sleep(self.retry_backoff_seconds * 2 ** attempt)

        raise FredAPIError(
            f"{endpoint} for {params.get('series_id')} gave up after "
            f"{self.max_retries + 1} attempts: {last_error}"
        )
    #pace calling to make sure we dont hit rate limit 
    def _wait_for_rate_limit(self):
        elapsed = time.monotonic() - self._last_request_at
        if elapsed < self.request_delay_seconds:
            time.sleep(self.request_delay_seconds - elapsed)
        self._last_request_at = time.monotonic()


# test client
# import json

# API_KEY = ""  # your key, temporary as before
# client = FredClient(api_key=API_KEY)

# pages = client.get_observations("PAYEMS")
# raw_text, params = pages[0]
# body = json.loads(raw_text)

# print("pages:", len(pages))
# print("count:", body["count"])
# print(body["observations"][:3])