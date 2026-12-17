
import re
import sys
from pathlib import Path
from html.parser import HTMLParser
from urllib.parse import urljoin

import requests


# ==========================================
# 1. CONFIGURATION
# ==========================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]

BASE_URL = "https://data.ris.ripe.net/rrc00/"

DOWNLOAD_DIR = PROJECT_ROOT / "data" / "raw" / "ris"

MAX_DOWNLOAD_SIZE = 100 * 1024 * 1024  # 100 MB

TIMEOUT = 60


# ==========================================
# 2. HTML LINK EXTRACTOR
# ==========================================

class LinkParser(HTMLParser):

    def __init__(self):
        super().__init__()
        self.links = []

    def handle_starttag(self, tag, attrs):

        if tag.lower() == "a":

            for key, value in attrs:

                if key.lower() == "href" and value:
                    self.links.append(value)


def get_links(url):

    response = requests.get(
        url,
        timeout=TIMEOUT
    )

    response.raise_for_status()

    parser = LinkParser()
    parser.feed(response.text)

    return parser.links


# ==========================================
# 3. FIND AVAILABLE MONTH DIRECTORIES
# ==========================================

def discover_month():

    print("\nSTEP 1: CONNECTING TO RIPE RIS")

    print("Archive:", BASE_URL)

    links = get_links(BASE_URL)

    months = []

    for link in links:

        match = re.search(
            r"(\d{4}\.\d{2})/?$",
            link
        )

        if match:
            months.append(match.group(1))

    months = sorted(set(months), reverse=True)

    if not months:
        raise RuntimeError(
            "No monthly archive directories were found."
        )

    print("\nAVAILABLE MONTH DIRECTORIES:")

    for month in months[:5]:
        print("-", month)

    return months


# ==========================================
# 4. DISCOVER BGP UPDATE FILES
# ==========================================

def discover_update_file(months):

    print("\nSTEP 2: SEARCHING FOR BGP UPDATE FILES")

    for month in months:

        month_url = urljoin(
            BASE_URL,
            month + "/"
        )

        print("\nChecking:", month_url)

        links = get_links(month_url)

        candidates = []

        for link in links:

            filename = link.split("/")[-1]

            match = re.search(
                r"updates?\.(\d{8})\.(\d{4})\.gz$",
                filename
            )

            if match:

                timestamp = (
                    match.group(1) + match.group(2)
                )

                candidates.append(
                    (timestamp, filename)
                )

        candidates.sort(reverse=True)

        if candidates:

            latest_filename = candidates[0][1]

            file_url = urljoin(
                month_url,
                latest_filename
            )

            print("Latest update found:", latest_filename)

            return file_url

    raise RuntimeError(
        "No BGP update files were found in the discovered months."
    )


# ==========================================
# 5. CHECK FILE SIZE
# ==========================================

def inspect_file_size(file_url):

    print("\nSTEP 3: CHECKING FILE SIZE")

    response = requests.head(
        file_url,
        allow_redirects=True,
        timeout=TIMEOUT
    )

    response.raise_for_status()

    size = response.headers.get("Content-Length")

    if size is None:

        raise RuntimeError(
            "Server did not provide Content-Length. "
            "Cannot safely check the download size."
        )

    size = int(size)

    print("File URL:", file_url)

    print(
        "Compressed size:",
        round(size / (1024 * 1024), 2),
        "MB"
    )

    if size > MAX_DOWNLOAD_SIZE:

        raise RuntimeError(
            "File exceeds the 100 MB safety limit. "
            "No file was downloaded."
        )

    return size


# ==========================================
# 6. DOWNLOAD SAMPLE
# ==========================================

def download_sample(file_url, expected_size):

    print("\nSTEP 4: DOWNLOADING BGP UPDATE SAMPLE")

    DOWNLOAD_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    filename = file_url.split("/")[-1]

    output_path = DOWNLOAD_DIR / filename

    downloaded = 0

    with requests.get(
        file_url,
        stream=True,
        timeout=TIMEOUT
    ) as response:

        response.raise_for_status()

        with open(output_path, "wb") as file:

            for chunk in response.iter_content(
                chunk_size=1024 * 1024
            ):

                if not chunk:
                    continue

                downloaded += len(chunk)

                if downloaded > MAX_DOWNLOAD_SIZE:

                    raise RuntimeError(
                        "Download exceeded the safety limit."
                    )

                file.write(chunk)

                print(
                    "Downloaded:",
                    round(downloaded / (1024 * 1024), 2),
                    "MB",
                    end="\r"
                )

    if downloaded != expected_size:

        raise RuntimeError(
            f"Downloaded {downloaded} bytes, "
            f"but expected {expected_size} bytes."
        )

    print("\nDOWNLOAD COMPLETED")

    print("Saved file:", output_path)

    print(
        "Final size:",
        round(downloaded / (1024 * 1024), 2),
        "MB"
    )

    return output_path


# ==========================================
# 7. VERIFY GZIP FILE
# ==========================================

def verify_gzip_file(file_path):

    import gzip

    print("\nSTEP 5: VERIFYING MRT COMPRESSED FILE")

    try:

        with gzip.open(file_path, "rb") as file:

            first_bytes = file.read(16)

        if len(first_bytes) < 12:

            raise RuntimeError(
                "File is too small to contain an MRT record header."
            )

        print("GZIP verification: PASSED")

        print(
            "First 16 decompressed bytes:",
            first_bytes.hex()
        )

        print(
            "MRT header timestamp:",
            int.from_bytes(first_bytes[0:4], "big")
        )

        print(
            "MRT record type:",
            int.from_bytes(first_bytes[4:6], "big")
        )

        print(
            "MRT subtype:",
            int.from_bytes(first_bytes[6:8], "big")
        )

        print(
            "MRT first record length:",
            int.from_bytes(first_bytes[8:12], "big")
        )

    except Exception as error:

        raise RuntimeError(
            f"GZIP/MRT verification failed: {error}"
        )


# ==========================================
# 8. MAIN
# ==========================================

def main():

    print("=" * 60)

    print("INTERNET-NERVE: RIPE RIS SOURCE INSPECTION")

    print("=" * 60)

    try:

        months = discover_month()

        file_url = discover_update_file(months)

        expected_size = inspect_file_size(file_url)

        file_path = download_sample(
            file_url,
            expected_size
        )

        verify_gzip_file(file_path)

        print("\n" + "=" * 60)

        print("RIPE RIS SOURCE INSPECTION COMPLETED")

        print("=" * 60)

        print("Source: RIPE RIS")

        print("Collector: rrc00")

        print("File:", file_path.name)

        print("Location:", file_path)

        print(
            "Compressed size:",
            round(file_path.stat().st_size / (1024 * 1024), 2),
            "MB"
        )

        print(
            "\nIMPORTANT: This is a compressed MRT file. "
            "The number of BGP records has not yet been counted."
        )

    except Exception as error:

        print("\nRIPE RIS INSPECTION FAILED")

        print("ERROR:", str(error))

        raise


if __name__ == "__main__":
    main()
