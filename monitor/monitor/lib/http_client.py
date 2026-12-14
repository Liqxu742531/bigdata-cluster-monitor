# -*- coding: utf-8 -*-
import requests
import logging

logger = logging.getLogger(__name__)


class SafeHTTPClient(object):
    """
    Unified HTTP client with timeout, retry, and error handling.
    Replaces scattered requests.get() / urllib2.urlopen() calls across all monitors.

    Features:
    - Configurable timeout on every request
    - Automatic retry on transient failures
    - Comprehensive error handling (connection, timeout, HTTP error, JSON parse)
    - Returns None on failure instead of raising exceptions
    """

    def __init__(self, timeout=10, retries=2):
        """
        Args:
            timeout: Request timeout in seconds (default 10)
            retries: Number of retry attempts on transient failures (default 2)
        """
        self.timeout = timeout
        self.retries = retries
        self.session = requests.Session()

    def get_json(self, url, params=None):
        """
        GET request returning parsed JSON or None on failure.
        Handles connection errors, timeouts, HTTP errors, and JSON parse errors.

        Args:
            url: URL to fetch
            params: Optional query parameters dict

        Returns:
            Parsed JSON (dict/list) or None on any failure
        """
        for attempt in range(1, self.retries + 1):
            try:
                resp = self.session.get(url, params=params, timeout=self.timeout)
                resp.raise_for_status()
                return resp.json()
            except requests.exceptions.Timeout:
                logger.warning("HTTP GET timeout (attempt %d/%d): %s", attempt, self.retries, url)
            except requests.exceptions.ConnectionError as e:
                logger.warning("HTTP GET connection error (attempt %d/%d): %s - %s",
                               attempt, self.retries, url, e)
            except requests.exceptions.HTTPError as e:
                logger.error("HTTP GET error (attempt %d/%d): %s - %s",
                             attempt, self.retries, url, e)
                return None  # HTTP errors are not retried
            except ValueError as e:
                logger.error("JSON parse error: %s - %s", url, e)
                return None  # Parse errors are not retried

        logger.error("All %d retries exhausted for: %s", self.retries, url)
        return None

    def get_text(self, url, params=None):
        """
        GET request returning raw text or None on failure.
        Useful for non-JSON endpoints.

        Args:
            url: URL to fetch
            params: Optional query parameters dict

        Returns:
            Response text or None on any failure
        """
        for attempt in range(1, self.retries + 1):
            try:
                resp = self.session.get(url, params=params, timeout=self.timeout)
                resp.raise_for_status()
                return resp.text
            except requests.exceptions.Timeout:
                logger.warning("HTTP GET timeout (attempt %d/%d): %s", attempt, self.retries, url)
            except requests.exceptions.ConnectionError as e:
                logger.warning("HTTP GET connection error (attempt %d/%d): %s - %s",
                               attempt, self.retries, url, e)
            except requests.exceptions.HTTPError as e:
                logger.error("HTTP GET error (attempt %d/%d): %s - %s",
                             attempt, self.retries, url, e)
                return None

        logger.error("All %d retries exhausted for: %s", self.retries, url)
        return None
