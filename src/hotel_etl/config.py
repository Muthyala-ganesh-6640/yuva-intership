"""Configuration, 14 Guwahati property definitions, and canonical mappings."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path


GUWAHATI_PROPERTIES = [
    ("GHW-01", "Brahmaputra Grand", "Fancy Bazar", 4.5, 85),
    ("GHW-02", "Kamakhya View Residency", "Kamakhya Foothills", 4.2, 60),
    ("GHW-03", "GS Road Business Inn", "GS Road", 4.3, 95),
    ("GHW-04", "Beltola Heritage Suites", "Beltola", 4.6, 70),
    ("GHW-05", "Uzan Bazar Riverfront", "Uzan Bazar", 4.4, 55),
    ("GHW-06", "Dispur Capital Comfort", "Dispur", 4.1, 80),
    ("GHW-07", "Paltan Bazar Transit Lodge", "Paltan Bazar", 3.8, 110),
    ("GHW-08", "Zoo Road Boutique Stay", "Zoo Road", 4.3, 50),
    ("GHW-09", "Six Mile Executive Hub", "Six Mile", 4.4, 90),
    ("GHW-10", "Khanapara Gateway Hotel", "Khanapara", 4.0, 75),
    ("GHW-11", "Jalukbari University Inn", "Jalukbari", 3.9, 65),
    ("GHW-12", "Chandmari Cultural Residency", "Chandmari", 4.2, 58),
    ("GHW-13", "Panbazar Orchid Plaza", "Panbazar", 4.5, 72),
    ("GHW-14", "Ganeshguri Courtyard", "Ganeshguri", 4.1, 88),
]

CANONICAL_ROOM_TYPES = [
    ("STD", "Standard Room", 1, 2, True),
    ("DLX", "Deluxe Room", 2, 3, True),
    ("EXEC", "Executive Room", 3, 2, True),
    ("SUITE", "Luxury Suite", 4, 4, True),
    ("FAM", "Family Suite", 5, 5, True),
]

# Each property uses slightly renamed room type strings in source PMS exports.
PROPERTY_ROOM_ALIASES: dict[str, dict[str, str]] = {
    "GHW-01": {"Classic Standard": "STD", "Deluxe AC": "DLX", "Exec King": "EXEC", "Maharaja Suite": "SUITE", "Family Quad": "FAM"},
    "GHW-02": {"Hill Standard": "STD", "Delux Room": "DLX", "Executive": "EXEC", "Temple View Suite": "SUITE", "Family Connect": "FAM"},
    "GHW-03": {"Biz Standard": "STD", "Superior Deluxe": "DLX", "Corp Exec": "EXEC", "Presidential Suite": "SUITE", "Team Family": "FAM"},
    "GHW-04": {"Heritage Std": "STD", "Delux": "DLX", "Exec Suite": "EXEC", "Royal Suite": "SUITE", "Heritage Family": "FAM"},
    "GHW-05": {"River Std": "STD", "DLX River": "DLX", "Executive Twin": "EXEC", "Brahmaputra Suite": "SUITE", "River Family": "FAM"},
    "GHW-06": {"Standard Non-Balcony": "STD", "Deluxe AC": "DLX", "Secretariat Exec": "EXEC", "Capital Suite": "SUITE", "Family 4-Bed": "FAM"},
    "GHW-07": {"Saver Single/Std": "STD", "DLX": "DLX", "Transit Exec": "EXEC", "Mini Suite": "SUITE", "Group Family": "FAM"},
    "GHW-08": {"Boutique Std": "STD", "Garden Deluxe": "DLX", "Studio Exec": "EXEC", "Orchid Suite": "SUITE", "Family Loft": "FAM"},
    "GHW-09": {"Hub Std": "STD", "Premium DLX": "DLX", "Executive Club": "EXEC", "Corner Suite": "SUITE", "Family Deluxe": "FAM"},
    "GHW-10": {"Highway Std": "STD", "Deluxe AC": "DLX", "Business Exec": "EXEC", "Gateway Suite": "SUITE", "Family Suite": "FAM"},
    "GHW-11": {"Campus Std": "STD", "Delux Room": "DLX", "Faculty Exec": "EXEC", "Chancellor Suite": "SUITE", "Family 2+2": "FAM"},
    "GHW-12": {"Standard Room": "STD", "Cultural Deluxe": "DLX", "Exec Queen": "EXEC", "Assam Silk Suite": "SUITE", "Family Wing": "FAM"},
    "GHW-13": {"Plaza Std": "STD", "Orchid Deluxe": "DLX", "Club Exec": "EXEC", "Orchid Suite": "SUITE", "Family Grand": "FAM"},
    "GHW-14": {"Courtyard Std": "STD", "Courtyard DLX": "DLX", "Exec King": "EXEC", "Courtyard Suite": "SUITE", "Family Suite": "FAM"},
}

ASSAM_HOLIDAYS = {
    "2026-01-14", "2026-01-15", "2026-01-26", "2026-04-14", "2026-04-15",
    "2026-08-15", "2026-10-02", "2026-10-20", "2026-11-08", "2026-12-25",
    "2026-12-31", "2027-01-01", "2027-01-14", "2027-01-15",
}


@dataclass
class PipelineConfig:
    """Runtime configuration for the Guwahati Hotel ETL pipeline."""

    db_url: str = field(
        default_factory=lambda: os.getenv("HOTEL_DW_DB_URL", "sqlite:///data/warehouse.db")
    )
    data_dir: Path = field(
        default_factory=lambda: Path(os.getenv("HOTEL_DATA_DIR", "data"))
    )
    api_base_url: str = field(
        default_factory=lambda: os.getenv("HOTEL_REVIEWS_API_URL", "local")
    )
    batch_size: int = field(
        default_factory=lambda: int(os.getenv("HOTEL_ETL_BATCH_SIZE", "10000"))
    )
    recon_tolerance_pct: float = field(
        default_factory=lambda: float(os.getenv("HOTEL_RECON_TOLERANCE_PCT", "0.1"))
    )
    alert_webhook_url: str | None = field(
        default_factory=lambda: os.getenv("ALERT_WEBHOOK_URL") or None
    )
    sql_dir: Path = field(
        default_factory=lambda: Path(__file__).resolve().parents[2] / "sql"
    )

    @property
    def raw_dir(self) -> Path:
        return self.data_dir / "raw"

    @property
    def api_store_dir(self) -> Path:
        return self.data_dir / "api_store"
