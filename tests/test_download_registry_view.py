"""Vue en lecture seule du registre de téléchargement : marques « données modifiées ».

La vue expose, par couple reporter x produit et par lot d'années, la marque de la
dernière modification des données (date et snapshot DuckLake) que les étapes aval
comparent à leur registre de fraîcheur.
"""

from __future__ import annotations

import json
from pathlib import Path

from armature.freshness import UpstreamMark, parse_instant
from trade_analysis.io.registry_views import DownloadRegistryView


def test_registry_view_exposes_data_modification_marks(tmp_path: Path) -> None:
    path = tmp_path / "registry.json"
    entries = {
        "q1": {"agency": "ESTAT", "dataflow": "DS", "last_download": "2026-10-14T03:00:00+00:00",
               "last_modified": "2026-10-02T03:00:00+00:00", "last_modified_snapshot": 12,
               "params": {"dimensions": {"reporter": "FR", "product": "01+02"}}},
        "q2": {"agency": "ESTAT", "dataflow": "DS", "last_download": "2026-10-14T03:00:00+00:00",
               "params": {"dimensions": {"reporter": "FR", "product": "02"}}},
        "q3": {"agency": "ESTAT", "dataflow": "DS", "last_download": "2026-10-14T03:00:00+00:00",
               "last_modified": None, "last_modified_snapshot": None,
               "params": {"dimensions": {"reporter": "DE", "product": "01"}}},
        "c1": {"agency": "COMTRADE", "dataflow": "C", "last_download": "2026-10-14T03:00:00+00:00",
               "last_modified": "2026-10-01T03:00:00+00:00", "last_modified_snapshot": 7,
               "params": {"periods": [2022, 2023], "products": ["01"]}},
    }
    path.write_text(json.dumps({"DOWNLOADS": entries}), encoding="utf-8")
    view = DownloadRegistryView(path)

    marks = view.pairs_last_modified()
    assert marks[("FR", "01")] == UpstreamMark(parse_instant("2026-10-02T03:00"), 12)
    # Requête sans last_modified enregistré : sa date de téléchargement fait office de
    # borne supérieure de la modification, combinée au snapshot de l'autre requête
    assert marks[("FR", "02")] == UpstreamMark(parse_instant("2026-10-14T03:00"), 12)
    # Requête toujours vide : marque vide, couple conservé (mêmes unités que last_download)
    assert marks[("DE", "01")].is_empty
    assert set(marks) == set(view.pairs_last_download())
    assert view.batches_marks_by_year()[2023][("01",)].snapshot == 7


def test_batch_redownload_of_unchanged_data_keeps_the_pair_marks(tmp_path: Path) -> None:
    # Base remplie par des requêtes unitaires, puis redemandée par lots à données égales :
    # statflows enregistre les lots sans modification (last_modified nul), les marques par
    # couple restent celles des requêtes unitaires et aucun partenaire n'est replanifié
    unit = {"agency": "ESTAT", "dataflow": "DS", "last_download": "2026-10-14T03:00:00+00:00"}
    entries = {
        "u1": {**unit, "last_modified": "2026-10-02T03:00:00+00:00", "last_modified_snapshot": 12,
               "params": {"dimensions": {"reporter": "FR", "product": "850110"}}},
        "u2": {**unit, "last_modified": "2026-10-03T03:00:00+00:00", "last_modified_snapshot": 13,
               "params": {"dimensions": {"reporter": "FR", "product": "850120"}}},
        # Produit toujours vide : couple présent, marque vide
        "u3": {**unit, "last_modified": None, "last_modified_snapshot": None,
               "params": {"dimensions": {"reporter": "FR", "product": "850190"}}},
    }
    path = tmp_path / "registry.json"
    path.write_text(json.dumps({"DOWNLOADS": entries}), encoding="utf-8")
    before = DownloadRegistryView(path).pairs_last_modified()

    entries["b1"] = {
        "agency": "ESTAT", "dataflow": "DS", "last_download": "2026-12-18T03:00:00+00:00",
        "last_modified": None, "last_modified_snapshot": None,
        "params": {"dimensions": {"reporter": "FR", "product": ["850110", "850120", "850190"]}},
    }
    path.write_text(json.dumps({"DOWNLOADS": entries}), encoding="utf-8")
    view = DownloadRegistryView(path)
    assert view.pairs_last_modified() == before
    assert before[("FR", "850190")].is_empty
    # Les couples du lot, produit vide compris, sont ceux des requêtes unitaires
    assert set(view.pairs_last_download()) == set(before)
